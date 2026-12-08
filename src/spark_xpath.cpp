//===----------------------------------------------------------------------===//
// XPath 1.0 as Spark 3.5.10's xpath family evaluates it: UDFXPathUtil compiles the path with javax.xml.xpath (Xalan)
// and evaluates it against the Document of a DOM that is not namespace aware. The XML reader keeps what that DOM
// keeps (whitespace text, comments, processing instructions); the evaluator follows Xalan where it departs from the
// XPath 1.0 recommendation (test/cases/xpath_full.sql records Spark's answers):
// - one unary minus only (UnaryExpr takes a single '-'), a number is Digits ('.' Digits?)? | '.' Digits
// - a numeric predicate compares position() with the number cast to an int ([1.5] is [1])
// - at the top level position() is -1 and last() 0; lang() is false (xml:lang is not in the XML namespace for a DOM
//   that is not namespace aware); a name test with a prefix matches nothing; xmlns attributes are not attributes
// - number to string: Java's Double.toString without the exponent, integral values without ".0"
// - a text node is the run of adjacent text and CDATA; xpath() returns the DOM value of its first part
//===----------------------------------------------------------------------===//
#include "spark_xpath.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <unordered_map>

namespace duckdb {
namespace spark_xpath {

//===----------------------------------------------------------------------===//
// The document
//===----------------------------------------------------------------------===//
enum class XKind : uint8_t { ROOT, ELEMENT, ATTRIBUTE, TEXT, COMMENT, PI, NAMESPACE };

struct XNode {
	XKind kind;
	string name;  // element / attribute name, PI target, namespace prefix
	string value; // attribute value, text (all parts), comment, PI data, namespace URI
	string first; // TEXT made of several DOM nodes (text and CDATA sections): the value of the first
	bool merged = false;
	bool cdata = false; // TEXT made only of CDATA sections (DOM2DTM types it CDATA_SECTION_NODE)
	XNode *parent = nullptr;
	vector<XNode *> children;
	vector<XNode *> attributes;
	uint32_t order = 0;     // document order
	uint32_t last_desc = 0; // the order of the last node of its subtree (itself when it has none)
	uint32_t index = 0;     // its position among its parent's children
};

struct XmlDocument {
	vector<XNode> pool; // reserved for the most nodes the text can hold, so that node pointers stay valid
	XNode *root = nullptr;
	vector<XNode *> nodes; // every node in document order (attributes after their element)
	XNode *xml_namespace = nullptr;

	XNode *Make(XKind kind) {
		if (pool.size() == pool.capacity()) {
			throw InternalException("XML node buffer exhausted");
		}
		pool.emplace_back();
		pool.back().kind = kind;
		return &pool.back();
	}
};

namespace {

[[noreturn]] void InvalidXml() {
	throw InvalidInputException("Invalid XML document");
}

void AppendUtf8(string &out, uint32_t cp) {
	if (cp < 0x80) {
		out += char(cp);
	} else if (cp < 0x800) {
		out += char(0xC0 | (cp >> 6));
		out += char(0x80 | (cp & 0x3F));
	} else if (cp < 0x10000) {
		out += char(0xE0 | (cp >> 12));
		out += char(0x80 | ((cp >> 6) & 0x3F));
		out += char(0x80 | (cp & 0x3F));
	} else {
		out += char(0xF0 | (cp >> 18));
		out += char(0x80 | ((cp >> 12) & 0x3F));
		out += char(0x80 | ((cp >> 6) & 0x3F));
		out += char(0x80 | (cp & 0x3F));
	}
}

struct XmlReader {
	XmlReader(const string &text_p, XmlDocument &doc_p) : text(text_p), doc(doc_p) {
	}
	const string &text;
	XmlDocument &doc;
	idx_t pos = 0;

	bool At(const char *s) const {
		return text.compare(pos, strlen(s), s) == 0;
	}
	idx_t Find(const char *s) const {
		auto at = text.find(s, pos);
		if (at == string::npos) {
			InvalidXml();
		}
		return at;
	}
	static string Decode(const string &s) {
		if (s.find('&') == string::npos) {
			return s;
		}
		string out;
		for (idx_t i = 0; i < s.size(); i++) {
			if (s[i] != '&') {
				out += s[i];
				continue;
			}
			auto end = s.find(';', i);
			if (end == string::npos) {
				InvalidXml();
			}
			auto entity = s.substr(i + 1, end - i - 1);
			if (entity == "lt") {
				out += '<';
			} else if (entity == "gt") {
				out += '>';
			} else if (entity == "amp") {
				out += '&';
			} else if (entity == "quot") {
				out += '"';
			} else if (entity == "apos") {
				out += '\'';
			} else if (entity.size() > 1 && entity[0] == '#') {
				bool hex = entity[1] == 'x';
				auto digits = entity.substr(hex ? 2 : 1);
				if (digits.empty() || digits.size() > 8) {
					InvalidXml();
				}
				char *stop;
				auto cp = strtoul(digits.c_str(), &stop, hex ? 16 : 10);
				if (*stop != '\0' || cp == 0 || cp > 0x10FFFF) {
					InvalidXml();
				}
				AppendUtf8(out, uint32_t(cp));
			} else {
				InvalidXml(); // an entity no DTD declares
			}
			i = end;
		}
		return out;
	}
	void SkipSpace() {
		while (pos < text.size() && isspace((unsigned char)text[pos])) {
			pos++;
		}
	}
	XNode *Comment() {
		auto end = Find("-->");
		auto node = doc.Make(XKind::COMMENT);
		node->value = text.substr(pos + 4, end - pos - 4);
		pos = end + 3;
		return node;
	}
	XNode *Pi() {
		auto end = Find("?>");
		auto body = text.substr(pos + 2, end - pos - 2);
		pos = end + 2;
		idx_t i = 0;
		while (i < body.size() && !isspace((unsigned char)body[i])) {
			i++;
		}
		auto node = doc.Make(XKind::PI);
		node->name = body.substr(0, i);
		while (i < body.size() && isspace((unsigned char)body[i])) {
			i++;
		}
		node->value = body.substr(i);
		return node;
	}
	void Doctype() {
		// <!DOCTYPE name ... [internal subset]>: skipped (no entity or ID it declares is used)
		int depth = 0;
		for (; pos < text.size(); pos++) {
			char c = text[pos];
			if (c == '[') {
				depth++;
			} else if (c == ']') {
				depth--;
			} else if (c == '>' && depth == 0) {
				pos++;
				return;
			}
		}
		InvalidXml();
	}
	void Document() {
		doc.root = doc.Make(XKind::ROOT);
		bool element = false;
		while (true) {
			SkipSpace();
			if (pos >= text.size()) {
				break;
			}
			if (At("<?")) {
				auto pi = Pi();
				if (!StringUtil::CIEquals(pi->name, "xml")) {
					pi->parent = doc.root;
					doc.root->children.push_back(pi);
				}
			} else if (At("<!--")) {
				auto comment = Comment();
				comment->parent = doc.root;
				doc.root->children.push_back(comment);
			} else if (At("<!DOCTYPE") && !element) {
				Doctype();
			} else if (text[pos] == '<' && !element) {
				auto node = Element();
				node->parent = doc.root;
				doc.root->children.push_back(node);
				element = true;
			} else {
				InvalidXml();
			}
		}
		if (!element) {
			InvalidXml();
		}
	}
	string Name() {
		idx_t start = pos;
		while (pos < text.size() && !isspace((unsigned char)text[pos]) && text[pos] != '>' && text[pos] != '/' &&
		       text[pos] != '=' && text[pos] != '<') {
			pos++;
		}
		if (pos == start) {
			InvalidXml();
		}
		return text.substr(start, pos - start);
	}
	void AddText(XNode *parent, const string &value, bool &open_text, bool cdata) {
		if (open_text && !parent->children.empty() && parent->children.back()->kind == XKind::TEXT) {
			auto &text = *parent->children.back();
			if (!text.merged) {
				text.first = text.value;
				text.merged = true;
			}
			text.value += value;
			text.cdata = text.cdata && cdata;
			return;
		}
		auto node = doc.Make(XKind::TEXT);
		node->value = value;
		node->cdata = cdata;
		node->parent = parent;
		parent->children.push_back(node);
		open_text = true;
	}
	static void SortAttributes(XNode &node) {
		if (node.attributes.size() > 1) {
			std::stable_sort(node.attributes.begin(), node.attributes.end(),
			                 [](const XNode *a, const XNode *b) { return a->name < b->name; });
		}
	}
	XNode *Element() {
		// the reader, the document order and the string-value recurse per level: a budget instead of the stack
		if (++depth > 2048) {
			InvalidXml();
		}
		pos++; // '<'
		auto node = doc.Make(XKind::ELEMENT);
		node->name = Name();
		while (true) {
			SkipSpace();
			if (pos >= text.size()) {
				InvalidXml();
			}
			if (text[pos] == '/') {
				if (!At("/>")) {
					InvalidXml();
				}
				pos += 2;
				depth--;
				SortAttributes(*node);
				return node;
			}
			if (text[pos] == '>') {
				pos++;
				break;
			}
			auto attr = Name();
			SkipSpace();
			if (pos >= text.size() || text[pos] != '=') {
				InvalidXml();
			}
			pos++;
			SkipSpace();
			if (pos >= text.size() || (text[pos] != '"' && text[pos] != '\'')) {
				InvalidXml();
			}
			char quote = text[pos++];
			auto end = text.find(quote, pos);
			if (end == string::npos) {
				InvalidXml();
			}
			auto value = Decode(text.substr(pos, end - pos));
			pos = end + 1;
			for (auto existing : node->attributes) {
				if (existing->name == attr) {
					InvalidXml();
				}
			}
			if (attr == "xmlns" || StringUtil::StartsWith(attr, "xmlns:")) {
				// a namespace declaration: no attribute of the DOM's XPath view (DOM2DTM makes it a namespace node)
				auto ns = doc.Make(XKind::NAMESPACE);
				ns->name = attr.size() > 6 ? attr.substr(6) : string();
				ns->value = value;
				ns->parent = node;
				declarations.push_back(ns);
				continue;
			}
			auto attribute = doc.Make(XKind::ATTRIBUTE);
			attribute->name = attr;
			attribute->value = value;
			attribute->parent = node;
			node->attributes.push_back(attribute);
		}
		// Xerces keeps an element's attributes sorted by name (AttributeMap)
		SortAttributes(*node);
		bool open_text = false;
		while (true) {
			if (pos >= text.size()) {
				InvalidXml();
			}
			if (At("</")) {
				pos += 2;
				auto name = Name();
				SkipSpace();
				if (name != node->name || pos >= text.size() || text[pos] != '>') {
					InvalidXml();
				}
				pos++;
				depth--;
				return node;
			}
			if (At("<!--")) {
				auto comment = Comment();
				comment->parent = node;
				node->children.push_back(comment);
				open_text = false;
			} else if (At("<![CDATA[")) {
				auto end = Find("]]>");
				auto value = text.substr(pos + 9, end - pos - 9);
				pos = end + 3;
				AddText(node, value, open_text, true);
			} else if (At("<?")) {
				auto pi = Pi();
				pi->parent = node;
				node->children.push_back(pi);
				open_text = false;
			} else if (text[pos] == '<') {
				auto child = Element();
				child->parent = node;
				node->children.push_back(child);
				open_text = false;
			} else {
				auto end = text.find('<', pos);
				if (end == string::npos) {
					InvalidXml();
				}
				auto value = Decode(text.substr(pos, end - pos));
				pos = end;
				AddText(node, value, open_text, false);
			}
		}
	}
	vector<XNode *> declarations;
	int depth = 0;
};

void Number(XNode *node, XmlDocument &doc) {
	node->order = uint32_t(doc.nodes.size());
	doc.nodes.push_back(node);
	for (auto attr : node->attributes) {
		attr->order = uint32_t(doc.nodes.size());
		attr->last_desc = attr->order;
		doc.nodes.push_back(attr);
	}
	for (idx_t k = 0; k < node->children.size(); k++) {
		node->children[k]->index = uint32_t(k);
		Number(node->children[k], doc);
	}
	node->last_desc = uint32_t(doc.nodes.size() - 1);
}

} // namespace

shared_ptr<XmlDocument> ParseXml(const string &xml) {
	auto doc = make_shared_ptr<XmlDocument>();
	// every node but the document and the xml namespace starts at a '<' (element, comment, PI), follows one (text) or
	// has an '=' (attribute, namespace declaration)
	idx_t bound = 3;
	for (auto c : xml) {
		bound += c == '<' ? 2 : c == '=' ? 1 : 0;
	}
	doc->pool.reserve(bound);
	doc->nodes.reserve(bound);
	XmlReader reader(xml, *doc);
	reader.Document();
	Number(doc->root, *doc);
	// the implicit xml namespace: one node Xalan's DOM2DTM shares between the elements
	doc->xml_namespace = doc->Make(XKind::NAMESPACE);
	doc->xml_namespace->name = "xml";
	doc->xml_namespace->value = "http://www.w3.org/XML/1998/namespace";
	doc->xml_namespace->order = uint32_t(doc->nodes.size());
	doc->xml_namespace->last_desc = doc->xml_namespace->order;
	return doc;
}

//===----------------------------------------------------------------------===//
// Values
//===----------------------------------------------------------------------===//
namespace {

using NodeList = vector<const XNode *>;

enum class VType : uint8_t { NODES, NUMBER, STRING, BOOLEAN };

struct Value {
	VType type = VType::BOOLEAN;
	NodeList nodes;
	double num = 0;
	string str;
	bool b = false;

	static Value Nodes(NodeList n) {
		Value v;
		v.type = VType::NODES;
		v.nodes = std::move(n);
		return v;
	}
	static Value Num(double d) {
		Value v;
		v.type = VType::NUMBER;
		v.num = d;
		return v;
	}
	static Value Str(string s) {
		Value v;
		v.type = VType::STRING;
		v.str = std::move(s);
		return v;
	}
	static Value Bool(bool b) {
		Value v;
		v.type = VType::BOOLEAN;
		v.b = b;
		return v;
	}
};

void StringValueInto(const XNode &node, string &out) {
	switch (node.kind) {
	case XKind::ROOT:
	case XKind::ELEMENT:
		for (auto child : node.children) {
			if (child->kind == XKind::TEXT) {
				out += child->value;
			} else if (child->kind == XKind::ELEMENT) {
				StringValueInto(*child, out);
			}
		}
		break;
	default:
		out += node.value;
	}
}

string StringValue(const XNode &node) {
	string out;
	StringValueInto(node, out);
	return out;
}

bool IsXmlSpace(char c) {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n';
}

//! XString.toDouble: XML whitespace around an optional '-', Digits ('.' Digits?)? | '.' Digits; NaN otherwise
double StringToNumber(const string &s) {
	idx_t i = 0, n = s.size();
	while (i < n && IsXmlSpace(s[i])) {
		i++;
	}
	while (n > i && IsXmlSpace(s[n - 1])) {
		n--;
	}
	idx_t start = i;
	if (i < n && s[i] == '-') {
		i++;
	}
	bool digits = false;
	while (i < n && isdigit((unsigned char)s[i])) {
		i++;
		digits = true;
	}
	if (i < n && s[i] == '.') {
		i++;
		while (i < n && isdigit((unsigned char)s[i])) {
			i++;
			digits = true;
		}
	}
	if (!digits || i != n) {
		return std::nan("");
	}
	return strtod(s.substr(start, n - start).c_str(), nullptr);
}

//! XNumber.str(): Java's Double.toString without an exponent; an integral value without ".0"; "-0" is "0"
string NumberToString(double d) {
	if (std::isnan(d)) {
		return "NaN";
	}
	if (std::isinf(d)) {
		return d > 0 ? "Infinity" : "-Infinity";
	}
	if (d == 0) {
		return "0";
	}
	// the shortest digits that read back as d (Double.toString's digits)
	char buffer[64];
	for (int precision = 1; precision <= 17; precision++) {
		snprintf(buffer, sizeof(buffer), "%.*e", precision - 1, d);
		if (strtod(buffer, nullptr) == d) {
			break;
		}
	}
	string text = buffer;
	bool negative = text[0] == '-';
	if (negative) {
		text = text.substr(1);
	}
	auto e = text.find('e');
	int exponent = std::stoi(text.substr(e + 1));
	string digits;
	for (idx_t i = 0; i < e; i++) {
		if (isdigit((unsigned char)text[i])) {
			digits += text[i];
		}
	}
	while (digits.size() > 1 && digits.back() == '0') {
		digits.pop_back();
	}
	// value = 0.digits * 10^(exponent + 1)
	int point = exponent + 1; // digits before the decimal point
	string out;
	if (point <= 0) {
		out = "0." + string(size_t(-point), '0') + digits;
	} else if (point >= int(digits.size())) {
		out = digits + string(size_t(point) - digits.size(), '0');
	} else {
		out = digits.substr(0, size_t(point)) + "." + digits.substr(size_t(point));
	}
	return negative ? "-" + out : out;
}

string ToString(const Value &v) {
	switch (v.type) {
	case VType::NODES:
		return v.nodes.empty() ? string() : StringValue(*v.nodes[0]);
	case VType::NUMBER:
		return NumberToString(v.num);
	case VType::STRING:
		return v.str;
	default:
		return v.b ? "true" : "false";
	}
}

double ToNumber(const Value &v) {
	switch (v.type) {
	case VType::NODES:
		return v.nodes.empty() ? std::nan("") : StringToNumber(StringValue(*v.nodes[0]));
	case VType::NUMBER:
		return v.num;
	case VType::STRING:
		return StringToNumber(v.str);
	default:
		return v.b ? 1 : 0;
	}
}

bool ToBoolean(const Value &v) {
	switch (v.type) {
	case VType::NODES:
		return !v.nodes.empty();
	case VType::NUMBER:
		return v.num != 0 && !std::isnan(v.num);
	case VType::STRING:
		return !v.str.empty();
	default:
		return v.b;
	}
}

const char *TypeTag(VType t) {
	switch (t) {
	case VType::NUMBER:
		return "#NUMBER";
	case VType::STRING:
		return "#STRING";
	case VType::BOOLEAN:
		return "#BOOLEAN";
	default:
		return "#NODESET";
	}
}

//! Java's (int) cast: truncation, NaN to 0, saturating
int64_t JavaInt(double d) {
	if (std::isnan(d)) {
		return 0;
	}
	if (d >= 2147483647.0) {
		return 2147483647;
	}
	if (d <= -2147483648.0) {
		return -2147483648LL;
	}
	return int64_t(d);
}

//===----------------------------------------------------------------------===//
// Code points (string-length, substring, translate count characters)
//===----------------------------------------------------------------------===//
vector<string> Characters(const string &s) {
	vector<string> out;
	for (idx_t i = 0; i < s.size();) {
		idx_t len = 1;
		auto c = (unsigned char)s[i];
		if (c >= 0xF0) {
			len = 4;
		} else if (c >= 0xE0) {
			len = 3;
		} else if (c >= 0xC0) {
			len = 2;
		}
		len = MinValue<idx_t>(len, s.size() - i);
		out.push_back(s.substr(i, len));
		i += len;
	}
	return out;
}

} // namespace

//===----------------------------------------------------------------------===//
// The expression
//===----------------------------------------------------------------------===//
namespace {

enum class Axis : uint8_t {
	ANCESTOR, ANCESTOR_OR_SELF, ATTRIBUTE, CHILD, DESCENDANT, DESCENDANT_OR_SELF, FOLLOWING, FOLLOWING_SIBLING,
	NAMESPACE, PARENT, PRECEDING, PRECEDING_SIBLING, SELF
};

enum class TestKind : uint8_t { NAME, ANY, PREFIX_ANY, NODE, TEXT, COMMENT, PI };

struct Expr;
using ExprP = unique_ptr<Expr>;

struct Step {
	Axis axis = Axis::CHILD;
	TestKind test = TestKind::NODE;
	string name; // NAME: the name test; PI: the target ("" for any)
	bool prefixed = false;
	//! the path is one Xalan evaluates with a DescendantIterator, which tests a name by the node's whole name (its
	//! DTM expanded type) and text() by the TEXT node type; other steps test the part of the name after the colon
	bool exact = false;
	vector<ExprP> predicates;
};

enum class EKind : uint8_t { NUMBER, STRING, VARIABLE, FUNCTION, BINARY, NEGATE, PATH, FILTER };

enum class Op : uint8_t { OR, AND, EQ, NE, LT, LE, GT, GE, ADD, SUB, MUL, DIV, MOD, UNION };

struct Expr {
	EKind kind;
	Op op = Op::OR;
	double num = 0;
	string str; // STRING value, VARIABLE / FUNCTION name
	vector<ExprP> args;
	// PATH: absolute, or relative to `args[0]` (FILTER) when it has one, or to the context node
	bool absolute = false;
	vector<Step> steps;
	vector<ExprP> predicates; // FILTER
	uint32_t height = 1;      // the evaluator recurses this deep
	bool grouped = false;     // written in parentheses (Xalan's OP_GROUP)
};

} // namespace

struct CompiledXPath {
	ExprP root;
	bool empty = false;
};

namespace {

[[noreturn]] void CompileError(const string &path, const string &message) {
	throw InvalidInputException("java.lang.RuntimeException: Invalid XPath '%s'javax.xml.transform.TransformerException: "
	                            "%s",
	                            path, message);
}

enum class Tok : uint8_t {
	END, NUMBER, LITERAL, NAME, STAR, VARIABLE, DOT, DOTDOT, AT, COMMA, LPAREN, RPAREN, LBRACKET, RBRACKET, SLASH,
	DSLASH, PIPE, PLUS, MINUS, EQ, NE, LT, LE, GT, GE, AXIS, OPNAME
};

struct Token {
	Tok type;
	string text;
	double num = 0;
};

bool NameStart(char c) {
	return isalpha((unsigned char)c) || c == '_' || (unsigned char)c >= 0x80;
}
//! Xalan's Lexer ends a token only at whitespace or one of these; any other character continues a name (a%b, a~b
//! and a;b are names that match nothing)
bool NameChar(char c) {
	return !IsXmlSpace(c) && !strchr("\"'()[]|/*+=,\\^!$<>@:", c) && c != '\0';
}

vector<Token> Lex(const string &path) {
	vector<Token> out;
	idx_t i = 0, n = path.size();
	auto operator_context = [&]() {
		// XPath 1.0 3.7: '*' is MultiplyOperator and a name an OperatorName when there is a preceding token that is
		// none of @ :: ( [ , or an operator
		if (out.empty()) {
			return false;
		}
		switch (out.back().type) {
		case Tok::AT:
		case Tok::AXIS:
		case Tok::LPAREN:
		case Tok::LBRACKET:
		case Tok::COMMA:
		case Tok::SLASH:
		case Tok::DSLASH:
		case Tok::PIPE:
		case Tok::PLUS:
		case Tok::MINUS:
		case Tok::EQ:
		case Tok::NE:
		case Tok::LT:
		case Tok::LE:
		case Tok::GT:
		case Tok::GE:
		case Tok::OPNAME:
			return false;
		case Tok::STAR:
			return out.back().text == "name"; // a name test '*' ends an operand; a multiply operator does not
		default:
			return true;
		}
	};
	while (i < n) {
		char c = path[i];
		if (IsXmlSpace(c)) {
			i++;
			continue;
		}
		Token t;
		if (isdigit((unsigned char)c) || (c == '.' && i + 1 < n && isdigit((unsigned char)path[i + 1]))) {
			idx_t start = i;
			while (i < n && isdigit((unsigned char)path[i])) {
				i++;
			}
			if (i < n && path[i] == '.') {
				i++;
				while (i < n && isdigit((unsigned char)path[i])) {
					i++;
				}
			}
			if (i < n && NameChar(path[i]) && path[i] != '-') {
				idx_t end = i;
				while (end < n && NameChar(path[end]) && path[end] != '-') {
					end++;
				}
				CompileError(path, path.substr(start, end - start) + " could not be formatted to a number!");
			}
			t.type = Tok::NUMBER;
			t.text = path.substr(start, i - start);
			t.num = strtod(t.text.c_str(), nullptr);
		} else if (c == '"' || c == '\'') {
			auto end = path.find(c, i + 1);
			if (end == string::npos) {
				CompileError(path, "misquoted literal... expected double quote!");
			}
			t.type = Tok::LITERAL;
			t.text = path.substr(i + 1, end - i - 1);
			i = end + 1;
		} else if (c == '$') {
			i++;
			idx_t start = i;
			while (i < n && (NameChar(path[i]) || path[i] == ':')) {
				i++;
			}
			t.type = Tok::VARIABLE;
			t.text = path.substr(start, i - start);
		} else if (NameStart(c)) {
			idx_t start = i;
			while (i < n && NameChar(path[i])) {
				i++;
			}
			string name = path.substr(start, i - start);
			if (operator_context() && (name == "and" || name == "or" || name == "mod" || name == "div")) {
				t.type = Tok::OPNAME;
				t.text = name;
			} else {
				// prefix:local or prefix:* (Xalan's ':' is a token of its own: blanks may follow it)
				idx_t c = i;
				while (c < n && IsXmlSpace(path[c])) {
					c++;
				}
				if (c + 1 < n && path[c] == ':' && path[c + 1] != ':') {
					if (c > i) {
						// a blank before the colon leaves Xalan an empty prefix
						CompileError(path, "Prefix must resolve to a namespace: ");
					}
					idx_t l = c + 1;
					while (l < n && IsXmlSpace(path[l])) {
						l++;
					}
					if (l < n && path[l] == '*') {
						name += ":*";
						i = l + 1;
					} else if (l < n && NameStart(path[l])) {
						i = l;
						name += ':';
						while (i < n && NameChar(path[i])) {
							name += path[i++];
						}
					}
				}
				idx_t j = i;
				while (j < n && IsXmlSpace(path[j])) {
					j++;
				}
				if (j + 1 < n && path[j] == ':' && path[j + 1] == ':') {
					t.type = Tok::AXIS;
					i = j + 2;
				} else {
					t.type = Tok::NAME;
				}
				t.text = name;
			}
		} else {
			i++;
			switch (c) {
			case '*':
				t.type = Tok::STAR;
				t.text = operator_context() ? "multiply" : "name";
				break;
			case '.':
				if (i < n && path[i] == '.') {
					i++;
					t.type = Tok::DOTDOT;
				} else {
					t.type = Tok::DOT;
				}
				if (i < n && NameChar(path[i])) {
					// Xalan's token goes on ('.-', '..a', '...'): no step
					idx_t start = t.type == Tok::DOT ? i - 1 : i - 2, end = i;
					while (end < n && NameChar(path[end])) {
						end++;
					}
					CompileError(path, "A location path was expected, but the following token was encountered:  " +
					                       path.substr(start, end - start));
				}
				break;
			case '@':
				t.type = Tok::AT;
				break;
			case ',':
				t.type = Tok::COMMA;
				break;
			case '(':
				t.type = Tok::LPAREN;
				break;
			case ')':
				t.type = Tok::RPAREN;
				break;
			case '[':
				t.type = Tok::LBRACKET;
				break;
			case ']':
				t.type = Tok::RBRACKET;
				break;
			case '/':
				if (i < n && path[i] == '/') {
					i++;
					t.type = Tok::DSLASH;
				} else {
					t.type = Tok::SLASH;
				}
				break;
			case '|':
				t.type = Tok::PIPE;
				break;
			case '+':
				t.type = Tok::PLUS;
				break;
			case '-':
				t.type = Tok::MINUS;
				break;
			case '=':
				t.type = Tok::EQ;
				break;
			case '!':
				if (i < n && path[i] == '=') {
					i++;
					t.type = Tok::NE;
					break;
				}
				CompileError(path, "Extra illegal tokens: '!'");
			case '<':
				if (i < n && path[i] == '=') {
					i++;
					t.type = Tok::LE;
				} else {
					t.type = Tok::LT;
				}
				break;
			case '>':
				if (i < n && path[i] == '=') {
					i++;
					t.type = Tok::GE;
				} else {
					t.type = Tok::GT;
				}
				break;
			default:
				if (NameChar(c)) {
					idx_t end = i;
					while (end < n && NameChar(path[end])) {
						end++;
					}
					CompileError(path, "A location path was expected, but the following token was encountered:  " +
					                       path.substr(i - 1, end - i + 1));
				}
				CompileError(path, string("Extra illegal tokens: '") + c + "'");
			}
		}
		out.push_back(std::move(t));
	}
	out.push_back(Token {Tok::END, "", 0});
	return out;
}

struct FunctionArity {
	const char *name;
	int min;
	int max; // -1: unbounded
};

const FunctionArity *FindFunction(const string &name) {
	static const FunctionArity FUNCTIONS[] = {
	    {"last", 0, 0},          {"position", 0, 0},         {"count", 1, 1},           {"id", 1, 1},
	    {"local-name", 0, 1},    {"namespace-uri", 0, 1},    {"name", 0, 1},            {"string", 0, 1},
	    {"concat", 2, -1},       {"starts-with", 2, 2},      {"contains", 2, 2},        {"substring-before", 2, 2},
	    {"substring-after", 2, 2}, {"substring", 2, 3},      {"string-length", 0, 1},   {"normalize-space", 0, 1},
	    {"translate", 3, 3},     {"boolean", 1, 1},          {"not", 1, 1},             {"true", 0, 0},
	    {"false", 0, 0},         {"lang", 1, 1},             {"number", 0, 1},          {"sum", 1, 1},
	    {"floor", 1, 1},         {"ceiling", 1, 1},          {"round", 1, 1}};
	for (auto &f : FUNCTIONS) {
		if (name == f.name) {
			return &f;
		}
	}
	return nullptr;
}

bool AxisFromName(const string &name, Axis &axis) {
	static const pair<const char *, Axis> AXES[] = {
	    {"ancestor", Axis::ANCESTOR},
	    {"ancestor-or-self", Axis::ANCESTOR_OR_SELF},
	    {"attribute", Axis::ATTRIBUTE},
	    {"child", Axis::CHILD},
	    {"descendant", Axis::DESCENDANT},
	    {"descendant-or-self", Axis::DESCENDANT_OR_SELF},
	    {"following", Axis::FOLLOWING},
	    {"following-sibling", Axis::FOLLOWING_SIBLING},
	    {"namespace", Axis::NAMESPACE},
	    {"parent", Axis::PARENT},
	    {"preceding", Axis::PRECEDING},
	    {"preceding-sibling", Axis::PRECEDING_SIBLING},
	    {"self", Axis::SELF}};
	for (auto &a : AXES) {
		if (name == a.first) {
			axis = a.second;
			return true;
		}
	}
	return false;
}

struct Parser {
	Parser(const string &path_p) : path(path_p), tokens(Lex(path_p)) {
	}
	const string &path;
	vector<Token> tokens;
	idx_t i = 0;
	int depth = 0;

	const Token &Peek(idx_t ahead = 0) const {
		return tokens[MinValue(i + ahead, tokens.size() - 1)];
	}
	bool Is(Tok t) const {
		return Peek().type == t;
	}
	bool IsOp(const char *name) const {
		return Peek().type == Tok::OPNAME && Peek().text == name;
	}
	void Expect(Tok t, const char *what) {
		if (!Is(t)) {
			Fail(string("Expected ") + what + ", but found: " + (Is(Tok::END) ? string() : Peek().text));
		}
		i++;
	}
	[[noreturn]] void Fail(const string &message) {
		CompileError(path, message);
	}
	struct DepthGuard {
		explicit DepthGuard(Parser &p_p) : p(p_p) {
			if (++p.depth > 512) {
				p.Fail("The expression is nested too deeply");
			}
		}
		~DepthGuard() {
			p.depth--;
		}
		Parser &p;
	};

	//! sets the height of a new expression from its operands' (long operator chains nest as deeply as parentheses)
	ExprP Finish(ExprP e) {
		uint32_t height = 0;
		for (auto &arg : e->args) {
			height = MaxValue(height, arg->height);
		}
		for (auto &predicate : e->predicates) {
			height = MaxValue(height, predicate->height);
		}
		for (auto &step : e->steps) {
			for (auto &predicate : step.predicates) {
				height = MaxValue(height, predicate->height);
			}
		}
		e->height = height + 1;
		if (e->height > 1024) {
			Fail("The expression is nested too deeply");
		}
		return e;
	}
	ExprP Binary(Op op, ExprP l, ExprP r) {
		auto e = make_uniq<Expr>();
		e->kind = EKind::BINARY;
		e->op = op;
		e->args.push_back(std::move(l));
		e->args.push_back(std::move(r));
		return Finish(std::move(e));
	}

	ExprP Parse() {
		auto e = Or();
		if (!Is(Tok::END)) {
			Fail("Extra illegal tokens: " + Peek().text);
		}
		return e;
	}
	ExprP Or() {
		DepthGuard guard(*this);
		auto e = And();
		while (IsOp("or")) {
			i++;
			e = Binary(Op::OR, std::move(e), And());
		}
		return e;
	}
	ExprP And() {
		auto e = Equality();
		while (IsOp("and")) {
			i++;
			e = Binary(Op::AND, std::move(e), Equality());
		}
		return e;
	}
	ExprP Equality() {
		auto e = Relational();
		while (Is(Tok::EQ) || Is(Tok::NE)) {
			auto op = Is(Tok::EQ) ? Op::EQ : Op::NE;
			i++;
			e = Binary(op, std::move(e), Relational());
		}
		return e;
	}
	ExprP Relational() {
		auto e = Additive();
		while (Is(Tok::LT) || Is(Tok::LE) || Is(Tok::GT) || Is(Tok::GE)) {
			auto t = Peek().type;
			auto op = t == Tok::LT ? Op::LT : t == Tok::LE ? Op::LE : t == Tok::GT ? Op::GT : Op::GE;
			i++;
			e = Binary(op, std::move(e), Additive());
		}
		return e;
	}
	ExprP Additive() {
		auto e = Multiplicative();
		while (Is(Tok::PLUS) || Is(Tok::MINUS)) {
			auto op = Is(Tok::PLUS) ? Op::ADD : Op::SUB;
			i++;
			e = Binary(op, std::move(e), Multiplicative());
		}
		return e;
	}
	ExprP Multiplicative() {
		auto e = Unary();
		while ((Is(Tok::STAR) && Peek().text == "multiply") || IsOp("div") || IsOp("mod")) {
			auto op = Is(Tok::STAR) ? Op::MUL : IsOp("div") ? Op::DIV : Op::MOD;
			i++;
			e = Binary(op, std::move(e), Unary());
		}
		return e;
	}
	ExprP Unary() {
		// Xalan's UnaryExpr takes one '-' (- - 3 is an error)
		if (Is(Tok::MINUS)) {
			i++;
			auto e = make_uniq<Expr>();
			e->kind = EKind::NEGATE;
			e->args.push_back(Union());
			return Finish(std::move(e));
		}
		return Union();
	}
	ExprP Union() {
		// Java 17's Xalan (UnionPathIterator.loadLocationPaths): a number or string literal operand after the first
		// ends the union, the operands from it on are dropped ('a | "s" | b' is a); a function, variable or
		// parenthesized operand is evaluated and must be a node-set. A literal first operand fails at run time.
		auto e = PathExpr();
		bool truncated = false;
		while (Is(Tok::PIPE)) {
			i++;
			auto operand = PathExpr();
			if (truncated) {
				continue;
			}
			if ((operand->kind == EKind::NUMBER || operand->kind == EKind::STRING) && !operand->grouped) {
				truncated = true;
				continue;
			}
			e = Binary(Op::UNION, std::move(e), std::move(operand));
		}
		return e;
	}
	bool StartsStep() const {
		switch (Peek().type) {
		case Tok::NAME:
		case Tok::STAR:
		case Tok::AXIS:
		case Tok::AT:
		case Tok::DOT:
		case Tok::DOTDOT:
			return true;
		default:
			return false;
		}
	}
	bool IsNodeType(const Token &t) const {
		return t.type == Tok::NAME &&
		       (t.text == "node" || t.text == "text" || t.text == "comment" || t.text == "processing-instruction");
	}
	ExprP PathExpr() {
		auto t = Peek().type;
		bool primary = t == Tok::NUMBER || t == Tok::LITERAL || t == Tok::VARIABLE || t == Tok::LPAREN ||
		               (t == Tok::NAME && Peek(1).type == Tok::LPAREN && !IsNodeType(Peek()));
		auto e = make_uniq<Expr>();
		e->kind = EKind::PATH;
		if (primary) {
			auto filter = make_uniq<Expr>();
			filter->kind = EKind::FILTER;
			filter->args.push_back(Primary());
			while (Is(Tok::LBRACKET)) {
				filter->predicates.push_back(Predicate());
			}
			if (!Is(Tok::SLASH) && !Is(Tok::DSLASH)) {
				if (filter->predicates.empty()) {
					return std::move(filter->args[0]);
				}
				return Finish(std::move(filter));
			}
			e->args.push_back(Finish(std::move(filter)));
			RelativeAfterSlash(*e);
			return Finish(std::move(e));
		}
		if (Is(Tok::SLASH)) {
			i++;
			e->absolute = true;
			if (StartsStep()) {
				Relative(*e);
			}
			return Finish(std::move(e));
		}
		if (Is(Tok::DSLASH)) {
			i++;
			e->absolute = true;
			e->steps.push_back(DescendantOrSelf());
			if (!StartsStep()) {
				Fail("A location path was expected, but the end of the XPath expression was found instead.");
			}
			Relative(*e);
			return Finish(std::move(e));
		}
		if (!StartsStep()) {
			if (Is(Tok::END)) {
				Fail("A location path was expected, but the end of the XPath expression was found instead.");
			}
			Fail("A location step was expected following the '/' or '//' token: " + Peek().text);
		}
		Relative(*e);
		return Finish(std::move(e));
	}
	//! Xalan's WalkerFactory.isOptimizableForDescendantIterator over the steps (the root counting as one): two or
	//! three steps of self / descendant(-or-self) / child, node() before the last, no predicate that might be
	//! positional, a child step only after descendant-or-self (or self and descendant)
	static bool DescendantIteratorForm(const Expr &e) {
		if (!e.args.empty()) {
			return false;
		}
		idx_t total = e.steps.size() + (e.absolute ? 1 : 0);
		if (total < 2 || total > 3) {
			return false;
		}
		bool found_ds = false, found_dor_ds = false, found_self = false;
		idx_t count = e.absolute ? 1 : 0;
		for (idx_t k = 0; k < e.steps.size(); k++) {
			auto &step = e.steps[k];
			count++;
			if (k > 0 && e.steps[k - 1].test != TestKind::NODE) {
				return false;
			}
			if (MightBeProximate(step.predicates)) {
				return false;
			}
			switch (step.axis) {
			case Axis::CHILD:
				if (!found_ds && !(found_dor_ds && found_self)) {
					return false;
				}
				break;
			case Axis::DESCENDANT_OR_SELF:
				found_ds = true;
				DUCKDB_EXPLICIT_FALLTHROUGH;
			case Axis::DESCENDANT:
				if (count == 3) {
					return false;
				}
				found_dor_ds = true;
				break;
			case Axis::SELF:
				if (count != 1) {
					return false;
				}
				found_self = true;
				break;
			default:
				return false;
			}
			if (k + 1 < e.steps.size() && !step.predicates.empty()) {
				return false;
			}
		}
		return true;
	}
	//! WalkerFactory.functionProximateOrContainsProximate / isProximateInnerExpr / mightBeProximate
	static bool FunctionProximate(const Expr &e) {
		if (e.str == "last" || e.str == "position") {
			return true;
		}
		for (auto &arg : e.args) {
			if (InnerProximate(*arg)) {
				return true;
			}
		}
		return false;
	}
	static bool IsComparison(const Expr &e) {
		return e.kind == EKind::BINARY &&
		       (e.op == Op::EQ || e.op == Op::LT || e.op == Op::LE || e.op == Op::GT || e.op == Op::GE);
	}
	static bool InnerProximate(const Expr &e) {
		if (e.grouped) {
			return true;
		}
		switch (e.kind) {
		case EKind::VARIABLE:
		case EKind::NUMBER:
		case EKind::STRING:
			return false;
		case EKind::PATH:
			return !e.args.empty();
		case EKind::FUNCTION:
			return FunctionProximate(e);
		default:
			return !IsComparison(e) || InnerProximate(*e.args[0]) || InnerProximate(*e.args[1]);
		}
	}
	static bool MightBeProximate(const vector<ExprP> &predicates) {
		for (auto &p : predicates) {
			auto &e = *p;
			if (e.grouped) {
				return true;
			}
			switch (e.kind) {
			case EKind::PATH:
				if (!e.args.empty()) {
					return true;
				}
				break;
			case EKind::FUNCTION:
				if (FunctionProximate(e)) {
					return true;
				}
				break;
			default:
				if (!IsComparison(e) || InnerProximate(*e.args[0]) || InnerProximate(*e.args[1])) {
					return true;
				}
			}
		}
		return false;
	}
	Step DescendantOrSelf() {
		Step s;
		s.axis = Axis::DESCENDANT_OR_SELF;
		s.test = TestKind::NODE;
		return s;
	}
	void RelativeAfterSlash(Expr &e) {
		while (Is(Tok::SLASH) || Is(Tok::DSLASH)) {
			bool descendant = Is(Tok::DSLASH);
			i++;
			if (descendant) {
				e.steps.push_back(DescendantOrSelf());
			}
			if (!StartsStep()) {
				Fail("A location path was expected, but the end of the XPath expression was found instead.");
			}
			e.steps.push_back(ParseStep());
		}
		if (DescendantIteratorForm(e)) {
			for (auto &step : e.steps) {
				step.exact = true;
			}
		}
		// '//x' (descendant-or-self::node()/child::x) is descendant::x when the child step has no predicate (a
		// positional predicate counts the children of each node)
		for (idx_t k = 0; k + 1 < e.steps.size(); k++) {
			auto &a = e.steps[k];
			auto &b = e.steps[k + 1];
			if (a.axis == Axis::DESCENDANT_OR_SELF && a.test == TestKind::NODE && a.predicates.empty() &&
			    b.axis == Axis::CHILD && b.predicates.empty()) {
				b.axis = Axis::DESCENDANT;
				e.steps.erase(e.steps.begin() + int64_t(k));
			}
		}
	}
	void Relative(Expr &e) {
		e.steps.push_back(ParseStep());
		RelativeAfterSlash(e);
	}
	Step ParseStep() {
		Step s;
		if (Is(Tok::DOT)) {
			i++;
			s.axis = Axis::SELF;
			s.test = TestKind::NODE;
			return s;
		}
		if (Is(Tok::DOTDOT)) {
			i++;
			s.axis = Axis::PARENT;
			s.test = TestKind::NODE;
			return s;
		}
		if (Is(Tok::AT)) {
			i++;
			s.axis = Axis::ATTRIBUTE;
		} else if (Is(Tok::AXIS)) {
			if (!AxisFromName(Peek().text, s.axis)) {
				Fail("illegal axis name: " + Peek().text);
			}
			i++;
		}
		// the node test
		if (Is(Tok::STAR) && Peek().text == "name") {
			i++;
			s.test = TestKind::ANY;
		} else if (Is(Tok::NAME)) {
			auto name = Peek().text;
			if (IsNodeType(Peek()) && Peek(1).type == Tok::LPAREN) {
				i += 2;
				if (name == "processing-instruction" && Is(Tok::LITERAL)) {
					s.name = Peek().text;
					i++;
				}
				Expect(Tok::RPAREN, "')'");
				s.test = name == "node"      ? TestKind::NODE
				         : name == "text"    ? TestKind::TEXT
				         : name == "comment" ? TestKind::COMMENT
				                             : TestKind::PI;
			} else {
				i++;
				if (StringUtil::EndsWith(name, ":*")) {
					s.test = TestKind::PREFIX_ANY;
				} else {
					s.test = TestKind::NAME;
					s.prefixed = name.find(':') != string::npos;
				}
				s.name = name;
			}
		} else {
			if (Is(Tok::END)) {
				Fail("A location path was expected, but the end of the XPath expression was found instead.");
			}
			Fail("A node test that matches either NCName:* or QName was expected.");
		}
		while (Is(Tok::LBRACKET)) {
			s.predicates.push_back(Predicate());
		}
		return s;
	}
	ExprP Predicate() {
		Expect(Tok::LBRACKET, "'['");
		if (Is(Tok::END)) {
			Fail("A location path was expected, but the end of the XPath expression was found instead.");
		}
		auto e = Or();
		Expect(Tok::RBRACKET, "']'");
		return e;
	}
	ExprP Primary() {
		auto e = make_uniq<Expr>();
		auto &t = Peek();
		switch (t.type) {
		case Tok::NUMBER:
			e->kind = EKind::NUMBER;
			e->num = t.num;
			i++;
			return e;
		case Tok::LITERAL:
			e->kind = EKind::STRING;
			e->str = t.text;
			i++;
			return e;
		case Tok::VARIABLE:
			e->kind = EKind::VARIABLE;
			e->str = t.text;
			i++;
			return e;
		case Tok::LPAREN: {
			i++;
			auto inner = Or();
			Expect(Tok::RPAREN, "')'");
			inner->grouped = true;
			return inner;
		}
		default:
			break;
		}
		// a function call
		e->kind = EKind::FUNCTION;
		e->str = t.text;
		i += 2; // name '('
		auto function = FindFunction(e->str);
		if (!function) {
			Fail("Could not find function: " + e->str);
		}
		if (!Is(Tok::RPAREN)) {
			while (true) {
				e->args.push_back(Or());
				if (Is(Tok::COMMA)) {
					i++;
					continue;
				}
				break;
			}
		}
		Expect(Tok::RPAREN, "')'");
		int count = int(e->args.size());
		if (count < function->min || (function->max >= 0 && count > function->max)) {
			Fail("ER_WRONG_NUMBER_ARGS: wrong number of arguments to " + e->str + "()");
		}
		return Finish(std::move(e));
	}
};

} // namespace

shared_ptr<CompiledXPath> CompileXPath(const string &path) {
	// one compiled expression per distinct path, per thread (bounded)
	thread_local unordered_map<string, shared_ptr<CompiledXPath>> cache;
	thread_local string last_path;
	thread_local shared_ptr<CompiledXPath> last;
	if (last && path == last_path) {
		return last;
	}
	auto entry = cache.find(path);
	if (entry != cache.end()) {
		last_path = path;
		last = entry->second;
		return last;
	}
	auto compiled = make_shared_ptr<CompiledXPath>();
	if (path.empty()) {
		compiled->empty = true;
	} else if (path.find_first_not_of(" \t\r\n") == string::npos) {
		CompileError(path, "Empty expression!");
	} else {
		if (path.size() > 100000) {
			CompileError(path, "The expression is too long");
		}
		Parser parser(path);
		compiled->root = parser.Parse();
	}
	if (cache.size() >= 64) {
		cache.clear();
	}
	cache.emplace(path, compiled);
	last_path = path;
	last = compiled;
	return compiled;
}

//===----------------------------------------------------------------------===//
// Evaluation
//===----------------------------------------------------------------------===//
namespace {

struct Context {
	const XNode *node;
	int64_t position;
	int64_t size;
};

struct Evaluator {
	Evaluator(const XmlDocument &doc_p, const string &xml_p) : doc(doc_p), xml(xml_p) {
	}
	const XmlDocument &doc;
	const string &xml;

	[[noreturn]] void RuntimeError(const string &message) {
		throw InvalidInputException("java.lang.RuntimeException: Invalid XML document: %s\n%s", message, xml);
	}
	NodeList AsNodes(Value v) {
		if (v.type != VType::NODES) {
			RuntimeError(string("com.sun.org.apache.xpath.internal.XPathException: Can not convert ") +
			             TypeTag(v.type) + " to a NodeList!");
		}
		return std::move(v.nodes);
	}

	static void SortUnique(NodeList &nodes) {
		std::sort(nodes.begin(), nodes.end(), [](const XNode *a, const XNode *b) { return a->order < b->order; });
		nodes.erase(std::unique(nodes.begin(), nodes.end()), nodes.end());
	}

	bool Matches(const Step &step, const XNode &node) const {
		XKind principal = step.axis == Axis::ATTRIBUTE   ? XKind::ATTRIBUTE
		                  : step.axis == Axis::NAMESPACE ? XKind::NAMESPACE
		                                                 : XKind::ELEMENT;
		switch (step.test) {
		case TestKind::NODE:
			return true;
		case TestKind::TEXT:
			return node.kind == XKind::TEXT && !(step.exact && node.cdata);
		case TestKind::COMMENT:
			return node.kind == XKind::COMMENT;
		case TestKind::PI:
			return node.kind == XKind::PI && (step.name.empty() || node.name == step.name);
		case TestKind::ANY:
			return node.kind == principal;
		case TestKind::PREFIX_ANY:
			return false; // the prefix resolves to no namespace in a DOM that is not namespace aware
		case TestKind::NAME:
			if (step.prefixed || node.kind != principal) {
				return false;
			}
			if (step.exact) {
				return node.name == step.name;
			}
			// DOM2DTM.getLocalName of a node without one: the name after its first colon
			auto colon = node.name.find(':');
			return colon == string::npos ? node.name == step.name
			                             : node.name.compare(colon + 1, string::npos, step.name) == 0;
		}
		return false;
	}

	//! The nodes of the step's axis from `node` that pass its node test, in the axis's order (reverse document order
	//! for the reverse axes)
	void AxisNodes(const Step &step, const XNode &node, NodeList &out) const {
		auto axis = step.axis;
		auto add = [&](const XNode *n) {
			if (Matches(step, *n)) {
				out.push_back(n);
			}
		};
		auto in_tree = [](const XNode &n) {
			return n.kind != XKind::ATTRIBUTE && n.kind != XKind::NAMESPACE;
		};
		switch (axis) {
		case Axis::SELF:
			add(&node);
			break;
		case Axis::CHILD:
			if (in_tree(node)) {
				for (auto child : node.children) {
					add(child);
				}
			}
			break;
		case Axis::ATTRIBUTE:
			if (node.kind == XKind::ELEMENT) {
				for (auto attr : node.attributes) {
					add(attr);
				}
			}
			break;
		case Axis::NAMESPACE:
			if (node.kind == XKind::ELEMENT) {
				add(doc.xml_namespace);
			}
			break;
		case Axis::PARENT:
			if (node.parent) {
				add(node.parent);
			}
			break;
		case Axis::ANCESTOR_OR_SELF:
			add(&node);
			DUCKDB_EXPLICIT_FALLTHROUGH;
		case Axis::ANCESTOR:
			for (auto p = node.parent; p; p = p->parent) {
				add(p);
			}
			break;
		case Axis::DESCENDANT_OR_SELF:
			add(&node);
			DUCKDB_EXPLICIT_FALLTHROUGH;
		case Axis::DESCENDANT:
			if (in_tree(node)) {
				for (uint32_t o = node.order + 1; o <= node.last_desc; o++) {
					if (in_tree(*doc.nodes[o])) {
						add(doc.nodes[o]);
					}
				}
			}
			break;
		case Axis::FOLLOWING_SIBLING:
		case Axis::PRECEDING_SIBLING: {
			if (!in_tree(node) || !node.parent) {
				break;
			}
			auto &siblings = node.parent->children;
			auto at = int64_t(node.index);
			if (axis == Axis::FOLLOWING_SIBLING) {
				for (auto k = idx_t(at) + 1; k < siblings.size(); k++) {
					add(siblings[k]);
				}
			} else {
				for (auto k = at; k-- > 0;) {
					add(siblings[k]);
				}
			}
			break;
		}
		case Axis::FOLLOWING: {
			// after the node in document order, not its descendants (an attribute's are its element's after it)
			uint32_t from = in_tree(node) ? node.last_desc + 1 : node.order + 1;
			for (uint32_t o = from; o < doc.nodes.size(); o++) {
				if (in_tree(*doc.nodes[o])) {
					add(doc.nodes[o]);
				}
			}
			break;
		}
		case Axis::PRECEDING: {
			// before the node in document order, not its ancestors
			const XNode *anchor = in_tree(node) ? &node : node.parent;
			if (!anchor) {
				break;
			}
			for (uint32_t o = anchor->order; o-- > 0;) {
				auto candidate = doc.nodes[o];
				if (!in_tree(*candidate) || candidate->last_desc >= anchor->order) {
					continue; // an attribute, or an ancestor (its subtree contains the anchor)
				}
				add(candidate);
			}
			break;
		}
		}
	}

	//! Filters `nodes` (in the axis or document order) by a predicate, with positions in that order
	void ApplyPredicate(const Expr &predicate, NodeList &nodes) {
		NodeList kept;
		int64_t size = int64_t(nodes.size());
		for (int64_t k = 0; k < size; k++) {
			Context ctx {nodes[k], k + 1, size};
			auto v = Eval(predicate, ctx);
			bool keep = v.type == VType::NUMBER ? (k + 1) == JavaInt(v.num) : ToBoolean(v);
			if (keep) {
				kept.push_back(nodes[k]);
			}
		}
		nodes = std::move(kept);
	}

	static bool InTree(const XNode &n) {
		return n.kind != XKind::ATTRIBUTE && n.kind != XKind::NAMESPACE;
	}
	//! Without a predicate a step's result is the union of its axis over the context nodes: for following and
	//! preceding that is the axis of one of them, for the sibling axes of one per parent (`nodes` in document order)
	static void Representatives(Axis axis, NodeList &nodes) {
		if (nodes.size() < 2) {
			return;
		}
		switch (axis) {
		case Axis::FOLLOWING: {
			auto bound = [](const XNode *n) {
				return InTree(*n) ? n->last_desc : n->order;
			};
			auto best = *std::min_element(nodes.begin(), nodes.end(),
			                              [&](const XNode *a, const XNode *b) { return bound(a) < bound(b); });
			nodes = {best};
			break;
		}
		case Axis::PRECEDING: {
			auto anchor = [](const XNode *n) {
				return InTree(*n) ? n->order : n->parent ? n->parent->order : 0;
			};
			auto best = *std::max_element(nodes.begin(), nodes.end(),
			                              [&](const XNode *a, const XNode *b) { return anchor(a) < anchor(b); });
			nodes = {best};
			break;
		}
		case Axis::FOLLOWING_SIBLING:
		case Axis::PRECEDING_SIBLING: {
			unordered_map<const XNode *, const XNode *> chosen; // parent -> its first (last) context child
			NodeList kept;
			for (auto n : nodes) {
				if (!InTree(*n) || !n->parent) {
					continue;
				}
				auto entry = chosen.emplace(n->parent, n);
				if (entry.second) {
					kept.push_back(n);
				} else if (axis == Axis::PRECEDING_SIBLING && n->index > entry.first->second->index) {
					std::replace(kept.begin(), kept.end(), entry.first->second, n);
					entry.first->second = n;
				}
			}
			nodes = std::move(kept);
			break;
		}
		default:
			break;
		}
	}

	NodeList EvalSteps(const Expr &e, NodeList current) {
		for (auto &step : e.steps) {
			if (step.predicates.empty()) {
				Representatives(step.axis, current);
			}
			NodeList next;
			NodeList matched;
			for (auto node : current) {
				if (step.predicates.empty()) {
					AxisNodes(step, *node, next);
					continue;
				}
				matched.clear();
				AxisNodes(step, *node, matched);
				for (auto &predicate : step.predicates) {
					ApplyPredicate(*predicate, matched);
				}
				next.insert(next.end(), matched.begin(), matched.end());
			}
			if (current.size() > 1 || step.axis == Axis::ANCESTOR || step.axis == Axis::ANCESTOR_OR_SELF ||
			    step.axis == Axis::PRECEDING || step.axis == Axis::PRECEDING_SIBLING) {
				SortUnique(next);
			}
			current = std::move(next);
		}
		return current;
	}

	static int Compare(Op op, double a, double b) {
		switch (op) {
		case Op::EQ:
			return a == b;
		case Op::NE:
			return a != b;
		case Op::LT:
			return a < b;
		case Op::LE:
			return a <= b;
		case Op::GT:
			return a > b;
		default:
			return a >= b;
		}
	}
	static Op Flip(Op op) {
		switch (op) {
		case Op::LT:
			return Op::GT;
		case Op::LE:
			return Op::GE;
		case Op::GT:
			return Op::LT;
		case Op::GE:
			return Op::LE;
		default:
			return op;
		}
	}

	bool CompareValues(Op op, const Value &l, const Value &r) {
		bool equality = op == Op::EQ || op == Op::NE;
		if (l.type == VType::NODES && r.type == VType::NODES) {
			for (auto a : l.nodes) {
				auto sa = StringValue(*a);
				for (auto b : r.nodes) {
					auto sb = StringValue(*b);
					if (equality ? ((sa == sb) == (op == Op::EQ))
					             : Compare(op, StringToNumber(sa), StringToNumber(sb))) {
						return true;
					}
				}
			}
			return false;
		}
		if (l.type == VType::NODES || r.type == VType::NODES) {
			bool left_nodes = l.type == VType::NODES;
			auto &nodes = left_nodes ? l : r;
			auto &other = left_nodes ? r : l;
			auto o = left_nodes ? op : Flip(op);
			if (other.type == VType::BOOLEAN) {
				bool a = ToBoolean(nodes);
				return equality ? ((a == other.b) == (o == Op::EQ)) : Compare(o, a ? 1 : 0, other.b ? 1 : 0);
			}
			for (auto node : nodes.nodes) {
				auto s = StringValue(*node);
				if (other.type == VType::NUMBER || !equality) {
					if (Compare(o, StringToNumber(s), ToNumber(other))) {
						return true;
					}
				} else if ((s == other.str) == (o == Op::EQ)) {
					return true;
				}
			}
			return false;
		}
		if (equality) {
			bool eq;
			if (l.type == VType::BOOLEAN || r.type == VType::BOOLEAN) {
				eq = ToBoolean(l) == ToBoolean(r);
			} else if (l.type == VType::NUMBER || r.type == VType::NUMBER) {
				eq = ToNumber(l) == ToNumber(r);
			} else {
				eq = l.str == r.str;
			}
			return eq == (op == Op::EQ);
		}
		return Compare(op, ToNumber(l), ToNumber(r));
	}

	Value Function(const Expr &e, const Context &ctx) {
		auto &name = e.str;
		auto arg = [&](idx_t k) {
			return Eval(*e.args[k], ctx);
		};
		auto string_arg = [&](idx_t k) {
			return ToString(arg(k));
		};
		auto context_string = [&]() {
			return e.args.empty() ? StringValue(*ctx.node) : string_arg(0);
		};
		auto first_node = [&]() -> const XNode * {
			if (e.args.empty()) {
				return ctx.node;
			}
			auto nodes = AsNodes(arg(0));
			if (nodes.empty()) {
				return nullptr;
			}
			return *std::min_element(nodes.begin(), nodes.end(),
			                         [](const XNode *a, const XNode *b) { return a->order < b->order; });
		};
		if (name == "last") {
			return Value::Num(double(ctx.size));
		}
		if (name == "position") {
			return Value::Num(double(ctx.position));
		}
		if (name == "count") {
			return Value::Num(double(AsNodes(arg(0)).size()));
		}
		if (name == "id") {
			return Value::Nodes({}); // no attribute is declared an ID
		}
		if (name == "local-name" || name == "name" || name == "namespace-uri") {
			auto node = first_node();
			if (!node || name == "namespace-uri") {
				return Value::Str("");
			}
			bool named = node->kind == XKind::ELEMENT || node->kind == XKind::ATTRIBUTE || node->kind == XKind::PI ||
			             node->kind == XKind::NAMESPACE;
			if (!named) {
				return Value::Str("");
			}
			if (name == "local-name") {
				auto colon = node->name.find(':');
				return Value::Str(colon == string::npos ? node->name : node->name.substr(colon + 1));
			}
			return Value::Str(node->name);
		}
		if (name == "string") {
			return Value::Str(context_string());
		}
		if (name == "concat") {
			string out;
			for (idx_t k = 0; k < e.args.size(); k++) {
				out += string_arg(k);
			}
			return Value::Str(out);
		}
		if (name == "starts-with") {
			return Value::Bool(StringUtil::StartsWith(string_arg(0), string_arg(1)));
		}
		if (name == "contains") {
			return Value::Bool(string_arg(0).find(string_arg(1)) != string::npos);
		}
		if (name == "substring-before" || name == "substring-after") {
			auto s = string_arg(0), t = string_arg(1);
			auto at = s.find(t);
			if (at == string::npos) {
				return Value::Str("");
			}
			return Value::Str(name == "substring-before" ? s.substr(0, at) : s.substr(at + t.size()));
		}
		if (name == "substring") {
			auto chars = Characters(string_arg(0));
			double start = std::round(ToNumber(arg(1)));
			// XPath rounds half up: round(1.5) is 2, round(-0.5) is -0
			start = std::floor(ToNumber(arg(1)) + 0.5);
			double end;
			if (e.args.size() == 3) {
				double length = std::floor(ToNumber(arg(2)) + 0.5);
				end = start + length;
			} else {
				end = std::numeric_limits<double>::infinity();
			}
			string out;
			for (idx_t k = 0; k < chars.size(); k++) {
				double position = double(k + 1);
				if (position >= start && position < end) {
					out += chars[k];
				}
			}
			return Value::Str(out);
		}
		if (name == "string-length") {
			return Value::Num(double(Characters(context_string()).size()));
		}
		if (name == "normalize-space") {
			auto s = context_string();
			string out;
			bool space = false;
			for (auto c : s) {
				if (IsXmlSpace(c)) {
					space = !out.empty();
					continue;
				}
				if (space) {
					out += ' ';
					space = false;
				}
				out += c;
			}
			return Value::Str(out);
		}
		if (name == "translate") {
			auto s = Characters(string_arg(0)), from = Characters(string_arg(1)), to = Characters(string_arg(2));
			string out;
			for (auto &c : s) {
				auto at = std::find(from.begin(), from.end(), c);
				if (at == from.end()) {
					out += c;
				} else if (idx_t(at - from.begin()) < to.size()) {
					out += to[at - from.begin()];
				}
			}
			return Value::Str(out);
		}
		if (name == "boolean") {
			return Value::Bool(ToBoolean(arg(0)));
		}
		if (name == "not") {
			return Value::Bool(!ToBoolean(arg(0)));
		}
		if (name == "true" || name == "false") {
			return Value::Bool(name == "true");
		}
		if (name == "lang") {
			arg(0);
			return Value::Bool(false); // xml:lang is not in the XML namespace in a DOM that is not namespace aware
		}
		if (name == "number") {
			return Value::Num(e.args.empty() ? StringToNumber(StringValue(*ctx.node)) : ToNumber(arg(0)));
		}
		if (name == "sum") {
			double total = 0;
			for (auto node : AsNodes(arg(0))) {
				total += StringToNumber(StringValue(*node));
			}
			return Value::Num(total);
		}
		if (name == "floor") {
			return Value::Num(std::floor(ToNumber(arg(0))));
		}
		if (name == "ceiling") {
			return Value::Num(std::ceil(ToNumber(arg(0))));
		}
		// round
		double d = ToNumber(arg(0));
		if (std::isnan(d) || std::isinf(d)) {
			return Value::Num(d);
		}
		if (d >= -0.5 && d < 0) {
			return Value::Num(-0.0);
		}
		if (d == 0) {
			return Value::Num(d);
		}
		return Value::Num(std::floor(d + 0.5));
	}

	Value Eval(const Expr &e, const Context &ctx) {
		switch (e.kind) {
		case EKind::NUMBER:
			return Value::Num(e.num);
		case EKind::STRING:
			return Value::Str(e.str);
		case EKind::VARIABLE:
			RuntimeError("javax.xml.transform.TransformerException: Attempting to resolve variable " + e.str +
			             ", but a variable resolver is not set.");
		case EKind::FUNCTION:
			return Function(e, ctx);
		case EKind::NEGATE:
			return Value::Num(-ToNumber(Eval(*e.args[0], ctx)));
		case EKind::FILTER: {
			auto nodes = AsNodes(Eval(*e.args[0], ctx));
			for (auto &predicate : e.predicates) {
				ApplyPredicate(*predicate, nodes);
			}
			return Value::Nodes(std::move(nodes));
		}
		case EKind::PATH: {
			NodeList start;
			if (e.absolute) {
				start.push_back(doc.root);
			} else if (!e.args.empty()) {
				start = AsNodes(Eval(*e.args[0], ctx));
			} else {
				start.push_back(ctx.node);
			}
			return Value::Nodes(EvalSteps(e, std::move(start)));
		}
		case EKind::BINARY:
			break;
		}
		switch (e.op) {
		case Op::OR:
			return Value::Bool(ToBoolean(Eval(*e.args[0], ctx)) || ToBoolean(Eval(*e.args[1], ctx)));
		case Op::AND:
			return Value::Bool(ToBoolean(Eval(*e.args[0], ctx)) && ToBoolean(Eval(*e.args[1], ctx)));
		case Op::UNION: {
			auto l = AsNodes(Eval(*e.args[0], ctx));
			auto r = AsNodes(Eval(*e.args[1], ctx));
			l.insert(l.end(), r.begin(), r.end());
			SortUnique(l);
			return Value::Nodes(std::move(l));
		}
		case Op::ADD:
		case Op::SUB:
		case Op::MUL:
		case Op::DIV:
		case Op::MOD: {
			double a = ToNumber(Eval(*e.args[0], ctx)), b = ToNumber(Eval(*e.args[1], ctx));
			switch (e.op) {
			case Op::ADD:
				return Value::Num(a + b);
			case Op::SUB:
				return Value::Num(a - b);
			case Op::MUL:
				return Value::Num(a * b);
			case Op::DIV:
				return Value::Num(a / b);
			default:
				return Value::Num(std::fmod(a, b)); // Java's %: the sign of the dividend
			}
		}
		default: {
			auto l = Eval(*e.args[0], ctx);
			auto r = Eval(*e.args[1], ctx);
			return Value::Bool(CompareValues(e.op, l, r));
		}
		}
	}

	Value Top(const CompiledXPath &path) {
		// the Document is the context node; Xalan's top level has no context list (position() -1, last() 0)
		Context ctx {doc.root, -1, 0};
		return Eval(*path.root, ctx);
	}
};

} // namespace

string EvaluateString(const XmlDocument &document, const CompiledXPath &path, const string &xml) {
	Evaluator ev(document, xml);
	return ToString(ev.Top(path));
}

double EvaluateNumber(const XmlDocument &document, const CompiledXPath &path, const string &xml) {
	Evaluator ev(document, xml);
	return ToNumber(ev.Top(path));
}

bool EvaluateBoolean(const XmlDocument &document, const CompiledXPath &path, const string &xml) {
	Evaluator ev(document, xml);
	return ToBoolean(ev.Top(path));
}

vector<std::pair<bool, string>> EvaluateNodeValues(const XmlDocument &document, const CompiledXPath &path,
                                              const string &xml) {
	Evaluator ev(document, xml);
	auto nodes = ev.AsNodes(ev.Top(path));
	vector<std::pair<bool, string>> out;
	for (auto node : nodes) {
		switch (node->kind) {
		case XKind::TEXT:
			out.emplace_back(true, node->merged ? node->first : node->value); // the run's first DOM text node
			break;
		case XKind::ATTRIBUTE:
		case XKind::COMMENT:
		case XKind::PI:
		case XKind::NAMESPACE:
			out.emplace_back(true, node->value);
			break;
		default:
			out.emplace_back(false, string()); // getNodeValue() of an element or the document is null
		}
	}
	return out;
}

} // namespace spark_xpath
} // namespace duckdb
