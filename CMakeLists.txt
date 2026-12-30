cmake_minimum_required(VERSION 3.5...3.29)

set(TARGET_NAME spark_dialect)
project(${TARGET_NAME})

include_directories(src/include)

set(EXTENSION_SOURCES
    src/spark_dialect_extension.cpp
    src/spark_tokenizer.cpp
    src/spark_grammar.cpp
    src/spark_functions.cpp
    src/spark_macros.cpp
    src/spark_library.cpp
    src/spark_java_regex.cpp
    src/spark_datetime.cpp
    src/spark_formats.cpp
    src/spark_json_path.cpp
    src/spark_extras.cpp
    src/spark_xpath.cpp
    src/spark_aggregates.cpp
    src/spark_format_string.cpp
    src/spark_types.cpp
    src/spark_type_coercion.cpp
    src/spark_conf.cpp
    src/spark_semantics.cpp
    src/spark_catalog.cpp
    src/spark_files.cpp
    src/spark_csv.cpp
    src/spark_text_files.cpp
    src/spark_write.cpp
    src/spark_script.cpp
    src/spark_hive.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})
