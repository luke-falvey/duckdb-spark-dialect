//===----------------------------------------------------------------------===//
// SELECT TRANSFORM (...) USING 'command' as Spark 3.5's SparkScriptTransformationExec runs it (a session without Hive),
// and the session's resources (ADD / LIST FILE, JAR, ARCHIVE).
//
// The tokenizer writes a transform as
//   SELECT <typed columns of split(line, delimiter)> FROM spark_script_transform(command, (SELECT spark_script_line(
//   delimiter, null text, inputs...) FROM ...))
// spark_script_transform feeds the lines of its input to `/bin/bash -c command` and returns the lines the command
// writes. Like Spark, it starts one process for each partition of the input that has rows (here: for each thread of
// DuckDB's operator, of which there is one), in a directory that holds the files of ADD FILE and is on its PATH.
//
// A command is external access: enable_external_access = false refuses it, as it refuses reading and writing files.
//===----------------------------------------------------------------------===//
#include "spark_script.hpp"

#include "spark_dialect.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/settings.hpp"

#include <map>

#if !defined(_WIN32) && !defined(__EMSCRIPTEN__)
#define SPARK_SCRIPT_PROCESSES
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fcntl.h>
#include <poll.h>
#include <spawn.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <sys/stat.h>
#ifdef __APPLE__
#include <crt_externs.h>
#define environ (*_NSGetEnviron())
#else
extern char **environ;
#endif
#endif

namespace duckdb {

static void CheckExternalAccess(ClientContext &context, const char *what) {
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		throw PermissionException("%s is disabled by the setting enable_external_access", what);
	}
}

//===----------------------------------------------------------------------===//
// The session's resources: SparkFiles.getRootDirectory and SparkContext.addedFiles
//===----------------------------------------------------------------------===//

class SparkResourceState final : public ClientContextState {
public:
	~SparkResourceState() override {
		if (directory.empty()) {
			return;
		}
		try {
			LocalFileSystem fs;
			fs.RemoveDirectory(directory);
		} catch (...) { // NOLINT: the temporary directory stays
		}
	}

	static shared_ptr<SparkResourceState> Get(ClientContext &context) {
		return context.registered_state->GetOrCreate<SparkResourceState>("spark_resources");
	}

	//! The directory scripts run in, created on first use
	string Directory() {
		lock_guard<mutex> guard(lock);
		if (directory.empty()) {
			LocalFileSystem fs;
#ifdef SPARK_SCRIPT_PROCESSES
			auto base = getenv("TMPDIR");
			string root = base && *base ? base : "/tmp";
#else
			string root = ".";
#endif
			auto path = fs.JoinPath(root, "spark-" + UUID::ToString(UUID::GenerateRandomUUID()));
			fs.CreateDirectory(path);
#ifdef SPARK_SCRIPT_PROCESSES
			// (the files of the session are the user's alone)
			if (chmod(path.c_str(), S_IRWXU) != 0) {
				fs.RemoveDirectory(path);
				throw IOException("Failed to create the directory for scripts: %s", path);
			}
#endif
			directory = path;
		}
		return directory;
	}

	mutex lock;
	//! URI as Spark lists it -> the name in the directory
	std::map<string, string> files;
	std::map<string, string> jars;

private:
	string directory;
};

//! Hadoop's Path(path).toUri of an absolute local path
static string ResourceUri(const string &path) {
	static const char *const HEX = "0123456789ABCDEF";
	string out = "file:";
	for (auto c : path) {
		auto u = uint8_t(c);
		if (StringUtil::CharacterIsAlphaNumeric(c) || strchr("/-_.~!$&'()*+,;=:@", c) || u >= 0x80) {
			out += c;
		} else {
			out += '%';
			out += HEX[u >> 4];
			out += HEX[u & 15];
		}
	}
	return out;
}

static string ResourcePath(const string &text) {
	string path = text;
	if (StringUtil::StartsWith(path, "file:")) {
		path = path.substr(5);
		while (path.size() > 1 && path[0] == '/' && path[1] == '/') {
			path = path.substr(1);
		}
	}
	LocalFileSystem fs;
	if (!fs.IsPathAbsolute(path)) {
		path = fs.JoinPath(FileSystem::GetWorkingDirectory(), path);
	}
	while (path.size() > 1 && path.back() == '/') {
		path.pop_back();
	}
	return path;
}

static string ReadWhole(FileSystem &fs, const string &path) {
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	auto size = NumericCast<idx_t>(handle->GetFileSize());
	string content(size, '\0');
	idx_t done = 0;
	while (done < size) {
		auto read = handle->Read(&content[done], size - done);
		if (read <= 0) {
			break;
		}
		done += NumericCast<idx_t>(read);
	}
	content.resize(done);
	return content;
}

static void CopyResource(FileSystem &fs, const string &source, const string &target) {
	if (fs.DirectoryExists(source)) {
		if (!fs.DirectoryExists(target)) {
			fs.CreateDirectory(target);
		}
		vector<string> names;
		fs.ListFiles(source, [&](const string &name, bool) { names.push_back(name); });
		for (auto &name : names) {
			CopyResource(fs, fs.JoinPath(source, name), fs.JoinPath(target, name));
		}
		return;
	}
	auto content = ReadWhole(fs, source);
	if (fs.FileExists(target)) {
		if (ReadWhole(fs, target) != content) {
			throw InvalidInputException("File %s exists and does not match contents of %s", target, ResourceUri(source));
		}
		return;
	}
	auto handle = fs.OpenFile(target, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	idx_t done = 0;
	while (done < content.size()) {
		done += NumericCast<idx_t>(handle->Write(&content[done], content.size() - done));
	}
	handle->Close();
#ifdef SPARK_SCRIPT_PROCESSES
	// FileUtil.chmod(target, "a+x")
	chmod(target.c_str(), S_IRWXU | S_IRGRP | S_IXGRP | S_IROTH | S_IXOTH);
#endif
}

//! spark_add_resource(kind, path): ADD FILE / JAR / ARCHIVE of one path
static void AddResourceFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	for (idx_t row = 0; row < args.size(); row++) {
		auto kind = args.data[0].GetValue(row).ToString();
		auto text = args.data[1].GetValue(row).ToString();
		CheckExternalAccess(context, "ADD FILE / JAR / ARCHIVE");
		auto &fs = FileSystem::GetFileSystem(context);
		auto path = ResourcePath(text);
		bool exists = fs.FileExists(path) || fs.DirectoryExists(path);
		auto resources = SparkResourceState::Get(context);
		auto name = fs.ExtractName(path);
		if (kind == "jar") {
			// (SparkContext.addJar logs a missing file, and the statement succeeds; no class is ever loaded from it)
			if (exists) {
				lock_guard<mutex> guard(resources->lock);
				resources->jars[ResourceUri(path)] = name;
			}
		} else if (!exists) {
			throw IOException(kind == "file" ? "File %s does not exist" : "%s",
			                  kind == "file" ? ResourceUri(path) : text);
		} else if (kind == "archive") {
			throw NotImplementedException("[UNSUPPORTED_FEATURE] The feature is not supported: ADD ARCHIVE of an existing "
			                              "file (the dialect does not unpack archives).");
		} else {
			auto directory = resources->Directory();
			lock_guard<mutex> guard(resources->lock);
			auto uri = ResourceUri(path);
			if (!resources->files.count(uri)) {
				CopyResource(fs, path, fs.JoinPath(directory, name));
				resources->files[uri] = name;
			}
		}
		result.SetValue(row, Value::BOOLEAN(true));
	}
}

struct ListResourcesData : public TableFunctionData {
	vector<string> rows;
};

struct ListResourcesState : public GlobalTableFunctionState {
	idx_t position = 0;
};

//! spark_list_resources(kind, paths): LIST FILES / JARS / ARCHIVES; `paths` NULL lists all
static unique_ptr<FunctionData> ListResourcesBind(ClientContext &context, TableFunctionBindInput &input,
                                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<ListResourcesData>();
	auto kind = input.inputs[0].ToString();
	auto resources = SparkResourceState::Get(context);
	unordered_set<string> wanted;
	bool all = input.inputs[1].IsNull();
	if (!all) {
		for (auto &path : ListValue::GetChildren(input.inputs[1])) {
			wanted.insert(ResourceUri(ResourcePath(path.ToString())));
		}
	}
	lock_guard<mutex> guard(resources->lock);
	if (kind != "archive") {
		for (auto &entry : kind == "file" ? resources->files : resources->jars) {
			if (all || wanted.count(entry.first)) {
				result->rows.push_back(entry.first);
			}
		}
	}
	return_types.push_back(LogicalType::VARCHAR);
	names.emplace_back("Results");
	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> ListResourcesInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<ListResourcesState>();
}

static void ListResourcesFunction(ClientContext &, TableFunctionInput &data_p, DataChunk &output) {
	auto &rows = data_p.bind_data->Cast<ListResourcesData>().rows;
	auto &state = data_p.global_state->Cast<ListResourcesState>();
	idx_t count = 0;
	for (; state.position < rows.size() && count < STANDARD_VECTOR_SIZE; state.position++, count++) {
		output.data[0].SetValue(count, Value(rows[state.position]));
	}
	output.SetCardinality(count);
}

//===----------------------------------------------------------------------===//
// The process
//===----------------------------------------------------------------------===//

//! How the bytes of a script's output become text: InputStreamReader(UTF_8) writes U+FFFD for what is no UTF-8
static string DecodeOutput(const char *data, idx_t size) {
	string out;
	idx_t i = 0;
	while (i < size) {
		auto b0 = uint8_t(data[i]);
		idx_t need;
		uint8_t lo = 0x80, hi = 0xBF;
		if (b0 < 0x80) {
			out += data[i++];
			continue;
		} else if (b0 >= 0xC2 && b0 <= 0xDF) {
			need = 1;
		} else if (b0 >= 0xE0 && b0 <= 0xEF) {
			need = 2;
			lo = b0 == 0xE0 ? 0xA0 : 0x80;
			hi = b0 == 0xED ? 0x9F : 0xBF;
		} else if (b0 >= 0xF0 && b0 <= 0xF4) {
			need = 3;
			lo = b0 == 0xF0 ? 0x90 : 0x80;
			hi = b0 == 0xF4 ? 0x8F : 0xBF;
		} else {
			out += "\xEF\xBF\xBD";
			i++;
			continue;
		}
		idx_t j = 1;
		for (; j <= need && i + j < size; j++) {
			auto c = uint8_t(data[i + j]);
			if (c < (j == 1 ? lo : 0x80) || c > (j == 1 ? hi : 0xBF)) {
				break;
			}
		}
		if (j == need + 1) {
			out.append(data + i, need + 1);
		} else {
			out += "\xEF\xBF\xBD";
		}
		i += j;
	}
	return out;
}

//! BufferedReader.readLine over the output read so far: a line ends at \n, \r or \r\n
struct LineBuffer {
	string data;
	idx_t position = 0;
	//! everything before `scanned` holds no end of a line
	idx_t scanned = 0;
	bool at_end = false;

	void Add(const char *bytes, idx_t size) {
		if (position > 0 && position >= data.size() / 2) {
			data.erase(0, position);
			scanned -= position;
			position = 0;
		}
		data.append(bytes, size);
	}
	//! The next line as start and size; false: there is none (yet)
	bool Next(idx_t &start, idx_t &size) {
		for (; scanned < data.size(); scanned++) {
			auto c = data[scanned];
			if (c != '\n' && c != '\r') {
				continue;
			}
			if (c == '\r' && scanned + 1 == data.size() && !at_end) {
				return false; // the \n of \r\n may follow
			}
			start = position;
			size = scanned - position;
			scanned += c == '\r' && scanned + 1 < data.size() && data[scanned + 1] == '\n' ? 2 : 1;
			position = scanned;
			return true;
		}
		if (at_end && position < data.size()) {
			start = position;
			size = data.size() - position;
			position = scanned;
			return true;
		}
		return false;
	}
};

#ifdef SPARK_SCRIPT_PROCESSES

//! No SIGPIPE from a write to a script that has gone: the signal is blocked in this thread and, if it was raised, taken
class PipeSignalGuard {
public:
	PipeSignalGuard() {
		sigemptyset(&pipe_set);
		sigaddset(&pipe_set, SIGPIPE);
		sigset_t pending;
		sigpending(&pending);
		was_pending = sigismember(&pending, SIGPIPE) == 1;
		blocked = !was_pending && pthread_sigmask(SIG_BLOCK, &pipe_set, &old_set) == 0;
	}
	~PipeSignalGuard() {
		if (!blocked) {
			return;
		}
		sigset_t pending;
		sigpending(&pending);
		if (sigismember(&pending, SIGPIPE) == 1) {
			int signal;
			sigwait(&pipe_set, &signal);
		}
		pthread_sigmask(SIG_SETMASK, &old_set, nullptr);
	}

private:
	sigset_t pipe_set;
	sigset_t old_set;
	bool was_pending = false;
	bool blocked = false;
};

class ScriptProcess {
public:
	ScriptProcess(ClientContext &context_p, const string &command) : context(context_p) {
		CheckExternalAccess(context, "SELECT TRANSFORM (running a script)");
		auto directory = SparkResourceState::Get(context)->Directory();
		int fds[6] = {-1, -1, -1, -1, -1, -1};
		for (int i = 0; i < 6; i += 2) {
			if (pipe(fds + i) != 0) {
				CloseAll(fds);
				throw IOException("Failed to start a script: %s", strerror(errno));
			}
		}
		for (auto fd : fds) {
			fcntl(fd, F_SETFD, FD_CLOEXEC);
		}
		// the environment, with the resource directory on the PATH
		vector<string> environment;
		string path = "PATH=";
		for (auto entry = environ; entry && *entry; entry++) {
			if (strncmp(*entry, "PATH=", 5) == 0) {
				path = *entry;
			} else {
				environment.emplace_back(*entry);
			}
		}
		environment.push_back(path + ":" + directory);
		vector<char *> envp;
		for (auto &entry : environment) {
			envp.push_back(&entry[0]);
		}
		envp.push_back(nullptr);
		// (posix_spawn has no portable way to set the directory: a first shell changes to it and becomes the second)
		string arguments[] = {"/bin/bash", "-c", "cd \"$1\" && exec /bin/bash -c \"$2\"", "/bin/bash", directory, command};
		vector<char *> argv;
		for (auto &argument : arguments) {
			argv.push_back(&argument[0]);
		}
		argv.push_back(nullptr);
		posix_spawn_file_actions_t actions;
		posix_spawnattr_t attributes;
		posix_spawn_file_actions_init(&actions);
		posix_spawnattr_init(&attributes);
		posix_spawn_file_actions_adddup2(&actions, fds[0], 0);
		posix_spawn_file_actions_adddup2(&actions, fds[3], 1);
		posix_spawn_file_actions_adddup2(&actions, fds[5], 2);
		// a group of its own, so that what the script starts ends with it; the default action for SIGPIPE
		sigset_t defaults, mask;
		sigemptyset(&defaults);
		sigaddset(&defaults, SIGPIPE);
		sigemptyset(&mask);
		posix_spawnattr_setsigdefault(&attributes, &defaults);
		posix_spawnattr_setsigmask(&attributes, &mask);
		posix_spawnattr_setpgroup(&attributes, 0);
		posix_spawnattr_setflags(&attributes,
		                         POSIX_SPAWN_SETPGROUP | POSIX_SPAWN_SETSIGDEF | POSIX_SPAWN_SETSIGMASK);
		auto error = posix_spawn(&pid, "/bin/bash", &actions, &attributes, argv.data(), envp.data());
		posix_spawn_file_actions_destroy(&actions);
		posix_spawnattr_destroy(&attributes);
		if (error != 0) {
			pid = -1;
			CloseAll(fds);
			throw IOException("Cannot run program \"/bin/bash\" (in directory \"%s\"): error=%d, %s", directory, error,
			                  strerror(error));
		}
		close(fds[0]);
		close(fds[3]);
		close(fds[5]);
		input = fds[1];
		output = fds[2];
		errors = fds[4];
		for (auto fd : {input, output, errors}) {
			fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
		}
	}

	~ScriptProcess() {
		Close(input);
		Close(output);
		Close(errors);
		if (pid > 0) {
			// the query ended before the script did (LIMIT, an error, an interrupt)
			kill(-pid, SIGKILL);
			while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {
			}
		}
	}

	//! Writes all of `data` to the script, reading its output meanwhile
	void Write(const string &data, LineBuffer &lines) {
		idx_t done = 0;
		while (done < data.size() && input >= 0) {
			if (!Poll(lines, true)) {
				continue;
			}
			PipeSignalGuard guard;
			auto written = write(input, data.data() + done, data.size() - done);
			if (written >= 0) {
				done += NumericCast<idx_t>(written);
			} else if (errno == EPIPE) {
				// the script reads no more
				Close(input);
			} else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
				throw IOException("Failed to write to a script: %s", strerror(errno));
			}
		}
	}

	//! Waits for more output, once the input is complete; at its end the exit status is checked
	void Read(LineBuffer &lines) {
		Close(input);
		Poll(lines, false);
		if (output < 0 && !lines.at_end) {
			lines.at_end = true;
		}
	}

	//! BaseScriptTransformationExec.checkFailureAndPropagate
	void Finish(LineBuffer &lines) {
		auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ExitTimeout());
		int status = 0;
		idx_t pause = 50;
		while (true) {
			auto waited = waitpid(pid, &status, WNOHANG);
			if (waited == pid) {
				break;
			}
			if (waited < 0 && errno != EINTR) {
				pid = -1;
				return;
			}
			if (std::chrono::steady_clock::now() >= deadline) {
				return; // Spark logs a warning and goes on
			}
			if (errors >= 0) {
				Poll(lines, false, 1);
			} else {
				std::this_thread::sleep_for(std::chrono::microseconds(pause));
				pause = MinValue<idx_t>(pause * 2, 10000);
			}
			CheckInterrupt();
		}
		pid = -1;
		// what it wrote to stderr last
		ReadAvailable(errors, [&](const char *bytes, idx_t size) { AddError(bytes, size); });
		auto code = WIFSIGNALED(status) ? 128 + WTERMSIG(status) : WEXITSTATUS(status);
		if (code != 0) {
			throw InvalidInputException("Subprocess exited with status %d. Error: %s.", code,
			                            DecodeOutput(error_text.data(), error_text.size()));
		}
	}

private:
	idx_t ExitTimeout() {
		// spark.sql.scriptTransformation.exitTimeoutInSeconds: a number is seconds (also '100ms', '1m')
		auto text = StringUtil::Lower(SparkConfGet(context, "spark.sql.scriptTransformation.exitTimeoutInSeconds"));
		char *unit = nullptr;
		auto value = std::strtoull(text.c_str(), &unit, 10);
		if (unit == text.c_str()) {
			return 10000;
		}
		string name = unit;
		value = MinValue<unsigned long long>(value, 100000000ULL);
		return name == "ms" ? value : name == "us" ? value / 1000 : value * 1000 *
		       (name == "m" || name == "min" ? 60 : name == "h" ? 3600 : name == "d" ? 86400 : 1);
	}

	static void Close(int &fd) {
		if (fd >= 0) {
			close(fd);
			fd = -1;
		}
	}

	static void CloseAll(int (&fds)[6]) {
		for (auto &fd : fds) {
			Close(fd);
		}
	}

	void CheckInterrupt() {
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
	}

	void AddError(const char *bytes, idx_t size) {
		// CircularBuffer(2048): the last bytes only
		error_text.append(bytes, size);
		if (error_text.size() > 2048) {
			error_text.erase(0, error_text.size() - 2048);
		}
	}

	template <class F>
	static void ReadAvailable(int &fd, F &&add) {
		char buffer[65536];
		while (fd >= 0) {
			auto count = read(fd, buffer, sizeof(buffer));
			if (count > 0) {
				add(buffer, NumericCast<idx_t>(count));
				if (idx_t(count) < sizeof(buffer)) {
					return;
				}
			} else if (count == 0) {
				Close(fd);
			} else if (errno == EAGAIN || errno == EWOULDBLOCK) {
				return;
			} else if (errno != EINTR) {
				Close(fd);
			}
		}
	}

	//! Waits until something can be done and reads what there is; true: the input can be written
	bool Poll(LineBuffer &lines, bool writing, int timeout = 100) {
		struct pollfd fds[3];
		nfds_t count = 0;
		int write_at = -1;
		if (output >= 0) {
			fds[count++] = {output, POLLIN, 0};
		}
		if (errors >= 0) {
			fds[count++] = {errors, POLLIN, 0};
		}
		if (writing && input >= 0) {
			write_at = int(count);
			fds[count++] = {input, POLLOUT, 0};
		}
		if (count == 0) {
			return false;
		}
		auto ready = poll(fds, count, timeout);
		CheckInterrupt();
		if (ready <= 0) {
			return false;
		}
		ReadAvailable(output, [&](const char *bytes, idx_t size) { lines.Add(bytes, size); });
		ReadAvailable(errors, [&](const char *bytes, idx_t size) { AddError(bytes, size); });
		return write_at >= 0 && fds[write_at].revents != 0;
	}

	ClientContext &context;
	pid_t pid = -1;
	int input = -1;
	int output = -1;
	int errors = -1;
	string error_text;
};

#else

class ScriptProcess {
public:
	ScriptProcess(ClientContext &, const string &) {
		throw NotImplementedException("[UNSUPPORTED_FEATURE] The feature is not supported: SELECT TRANSFORM on this "
		                              "platform (it runs /bin/bash).");
	}
	void Write(const string &, LineBuffer &) {
	}
	void Read(LineBuffer &) {
	}
	void Finish(LineBuffer &) {
	}
};

#endif

//===----------------------------------------------------------------------===//
// spark_script_transform(command, input)
//===----------------------------------------------------------------------===//

struct ScriptData : public TableFunctionData {
	string command;
};

struct ScriptGlobalState : public GlobalTableFunctionState {
	// the rows reach the script in order, all of them the same process
	idx_t MaxThreads() const override {
		return 1;
	}
};

struct ScriptLocalState : public LocalTableFunctionState {
	unique_ptr<ScriptProcess> process;
	LineBuffer lines;
	bool written = false;
};

static unique_ptr<FunctionData> ScriptBind(ClientContext &, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<ScriptData>();
	result->command = input.inputs[0].ToString();
	return_types.push_back(LogicalType::VARCHAR);
	names.emplace_back("line");
	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> ScriptInitGlobal(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<ScriptGlobalState>();
}

static unique_ptr<LocalTableFunctionState> ScriptInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                           GlobalTableFunctionState *) {
	return make_uniq<ScriptLocalState>();
}

//! Moves lines to the output; true: it is full
static bool EmitLines(LineBuffer &lines, DataChunk &output) {
	idx_t count = 0;
	auto &vector = output.data[0];
	auto data = FlatVector::GetDataMutable<string_t>(vector);
	idx_t start, size;
	while (count < STANDARD_VECTOR_SIZE && lines.Next(start, size)) {
		data[count++] = StringVector::AddString(vector, DecodeOutput(lines.data.data() + start, size));
	}
	output.SetCardinality(count);
	return count == STANDARD_VECTOR_SIZE;
}

static OperatorResultType ScriptFunction(ExecutionContext &context, TableFunctionInput &data_p, DataChunk &input,
                                         DataChunk &output) {
	auto &state = data_p.local_state->Cast<ScriptLocalState>();
	if (!state.written && input.size() > 0) {
		if (!state.process) {
			state.process = make_uniq<ScriptProcess>(context.client, data_p.bind_data->Cast<ScriptData>().command);
		}
		string text;
		UnifiedVectorFormat format;
		input.data[0].ToUnifiedFormat(input.size(), format);
		auto rows = UnifiedVectorFormat::GetData<string_t>(format);
		for (idx_t i = 0; i < input.size(); i++) {
			auto &row = rows[format.sel->get_index(i)];
			text.append(row.GetData(), row.GetSize());
			text += '\n';
		}
		state.process->Write(text, state.lines);
		state.written = true;
	}
	if (EmitLines(state.lines, output)) {
		return OperatorResultType::HAVE_MORE_OUTPUT;
	}
	state.written = false;
	return OperatorResultType::NEED_MORE_INPUT;
}

static OperatorFinalizeResultType ScriptFinal(ExecutionContext &, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.local_state->Cast<ScriptLocalState>();
	// (an input without rows starts no script)
	while (state.process) {
		if (!state.lines.at_end) {
			state.process->Read(state.lines);
		}
		EmitLines(state.lines, output);
		if (output.size() > 0) {
			return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
		}
		if (state.lines.at_end) {
			state.process->Finish(state.lines);
			state.process.reset();
		}
	}
	output.SetCardinality(0);
	return OperatorFinalizeResultType::FINISHED;
}

void RegisterSparkScript(ExtensionLoader &loader) {
	auto varchar = LogicalType::VARCHAR;
	TableFunction script("spark_script_transform",
	                     FunctionSignature()
	                         .AddPositionalOnly("command", varchar)
	                         .AddPositionalOnly("input", LogicalType::TABLE),
	                     nullptr, ScriptBind, ScriptInitGlobal, ScriptInitLocal);
	script.in_out_function = ScriptFunction;
	script.in_out_function_final = ScriptFinal;
	loader.RegisterFunction(script);

	TableFunction list("spark_list_resources",
	                   FunctionSignature()
	                       .AddPositionalOnly("kind", varchar)
	                       .AddPositionalOnly("paths", LogicalType::LIST(varchar)),
	                   ListResourcesFunction, ListResourcesBind, ListResourcesInit);
	loader.RegisterFunction(list);

	ScalarFunction add(Identifier("spark_add_resource"), {varchar, varchar}, LogicalType::BOOLEAN, AddResourceFunction);
	add.SetVolatile();
	add.SetFallible();
	loader.RegisterFunction(add);
}

} // namespace duckdb
