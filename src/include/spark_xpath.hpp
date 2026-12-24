//===----------------------------------------------------------------------===//
// XPath 1.0 over a small XML reader, as Spark 3.5.10's xpath family evaluates it (UDFXPathUtil: javax.xml.xpath,
// i.e. Xalan's XPath over a DOM that is not namespace aware)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include <utility>

namespace duckdb {
namespace spark_xpath {

struct XmlDocument;
struct CompiledXPath;

//! Parses an XML document; throws InvalidInputException("Invalid XML document") for malformed input
shared_ptr<XmlDocument> ParseXml(const string &xml);

//! Compiles an XPath 1.0 expression; throws InvalidInputException with Spark's "Invalid XPath '...'" message. Compiled
//! expressions are cached per thread (the path of a call is usually a constant).
shared_ptr<CompiledXPath> CompileXPath(const string &path);

//! The value of the expression, converted as javax.xml.xpath does for XPathConstants.STRING / NUMBER / BOOLEAN
string EvaluateString(const XmlDocument &document, const CompiledXPath &path, const string &xml);
double EvaluateNumber(const XmlDocument &document, const CompiledXPath &path, const string &xml);
bool EvaluateBoolean(const XmlDocument &document, const CompiledXPath &path, const string &xml);
//! XPathConstants.NODESET: each node's DOM node value (false: null, an element or the document); an expression that
//! is not a node set raises Spark's "Can not convert #NUMBER to a NodeList!"
vector<std::pair<bool, string>> EvaluateNodeValues(const XmlDocument &document, const CompiledXPath &path, const string &xml);

} // namespace spark_xpath
} // namespace duckdb
