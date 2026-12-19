/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.apache.spark.sql.flint.storage

import scala.io.Source

import org.apache.spark.FlintSuite
import org.apache.spark.sql.connector.expressions.{FieldReference, GeneralScalarExpression, LiteralValue}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.flint.datatype.{FlintDataType, FlintMetadataExtensions}
import org.apache.spark.sql.flint.datatype.FlintMetadataExtensions.MetadataBuilderExtension
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types._

class FlintQueryCompilerSuite extends FlintSuite {

  test("compile a list of expressions should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        Array(EqualTo("aInt", 1).toV2, EqualTo("aString", "s").toV2))
    assertResult(
      """{"bool":{"filter":[{"term":{"aInt":{"value":1}}},{"term":{"aString":{"value":"s"}}}]}}""")(
      query)
  }

  test("compile a list of expressions contain one expression should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(Array(EqualTo("aInt", 1).toV2))
    assertResult("""{"term":{"aInt":{"value":1}}}""")(query)
  }

  test("compile a empty list of expressions should return empty") {
    val query =
      FlintQueryCompiler(schema()).compile(Array.empty[Predicate])
    assert(query.isEmpty)
  }

  test("compile unsupported expression abs(aInt) should return empty string") {
    val query = FlintQueryCompiler(schema()).compile(
      // SPARK V2ExpressionBuilder define the expression.
      new GeneralScalarExpression("ABS", Array(FieldReference.apply("aInt"))))
    assert(query.isEmpty)
  }

  test("compile and(aInt=1, aString=s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(And(EqualTo("aInt", 1), EqualTo("aString", "s")).toV2)
    assertResult(
      """{"bool":{"filter":[{"term":{"aInt":{"value":1}}},{"term":{"aString":{"value":"s"}}}]}}""")(
      query)
  }

  test("compile or(aInt=1, aString=s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(Or(EqualTo("aInt", 1), EqualTo("aString", "s")).toV2)
    // scalastyle:off
    assertResult(
      """{"bool":{"should":[{"bool":{"filter":{"term":{"aInt":{"value":1}}}}},{"bool":{"filter":{"term":{"aString":{"value":"s"}}}}}]}}""")(
      query)
    // scalastyle:on
  }

  test("compile and(aInt>1, aString>s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(GreaterThan("aInt", 1), GreaterThan("aString", "s")).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"gt":1}}},{"range":{"aString":{"gt":"s"}}}]}}""")(
      query)
  }

  test("compile and(aInt>=1, aString>=s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(GreaterThanOrEqual("aInt", 1), GreaterThanOrEqual("aString", "s")).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"gte":1}}},{"range":{"aString":{"gte":"s"}}}]}}""")(
      query)
  }

  test("compile and(aInt<1, aString<s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(LessThan("aInt", 1), LessThan("aString", "s")).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"lt":1}}},{"range":{"aString":{"lt":"s"}}}]}}""")(
      query)
  }

  test("compile and(aInt<=1, aString<=s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(LessThanOrEqual("aInt", 1), LessThanOrEqual("aString", "s")).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"lte":1}}},{"range":{"aString":{"lte":"s"}}}]}}""")(
      query)
  }

  test("compile aInt IN (1, 2, 3) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(In("aInt", Array(1, 2, 3)).toV2)
    assertResult("""{"terms":{"aInt":[1,2,3]}}""")(query)
  }

  test("compile STARTS_WITH(aString, s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(StringStartsWith("aString", "s").toV2)
    assertResult("""{"prefix":{"aString":{"value":"s"}}}""")(query)
  }

  test("compile CONTAINS(aString, s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(StringContains("aString", "s").toV2)
    assertResult("""{"wildcard":{"aString":{"value":"*s*"}}}""")(query)
  }

  test("compile CONTAINS(aText, s) should use match query") {
    val query =
      FlintQueryCompiler(schema()).compile(StringContains("aText", "s").toV2)
    assertResult("""{"match":{"aText":{"query":"s"}}}""")(query)
  }

  test("compile ENDS_WITH(aString, s) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(StringEndsWith("aString", "s").toV2)
    assertResult("""{"wildcard":{"aString":{"value":"*s"}}}""")(query)
  }

  test("compile IS_NULL(aString) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(IsNull("aString").toV2)
    assertResult("""{"bool":{"must_not":{"exists":{"field":"aString"}}}}""")(query)
  }

  test("compile IS_NOT_NULL(aString) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(IsNotNull("aString").toV2)
    assertResult("""{"exists":{"field":"aString"}}""")(query)
  }

  test("compile BLOOM_FILTER_MIGHT_CONTAIN(aInt, 1) successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        new Predicate(
          "BLOOM_FILTER_MIGHT_CONTAIN",
          Array(FieldReference("aInt"), LiteralValue(1, IntegerType))))

    val code = Source.fromResource("bloom_filter_query.script").getLines().mkString(" ")
    assertResult(s"""
         |{
         |  "bool": {
         |    "filter": {
         |      "script": {
         |        "script": {
         |          "lang": "painless",
         |          "source": "$code",
         |          "params": {
         |            "fieldName": "aInt",
         |            "value": 1
         |          }
         |        }
         |      }
         |    }
         |  }
         |}
         |""".stripMargin)(query)
  }

  test("compile text field with keyword subfield should use term query on subfield") {
    val schema = StructType(
      Seq(
        StructField(
          "city",
          StringType,
          nullable = true,
          new MetadataBuilder().withTextField
            .withMultiFields(Map("city.raw" -> "keyword"))
            .build())))
    val query = FlintQueryCompiler(schema).compile(EqualTo("city", "Seattle").toV2)
    assertResult("""{"term":{"city.raw":{"value":"Seattle"}}}""")(query)
  }

  private val boundedKeywordMapping =
    """{"properties":{"city":{"type":"text","fields":{"raw":{"type":"keyword","ignore_above":3}}}}}"""

  private val unboundedKeywordMapping =
    """{"properties":{"city":{"type":"text","fields":{"raw":{"type":"keyword"}}}}}"""

  test("decline text equality above the keyword subfield ignore_above limit") {
    val compiler = FlintQueryCompiler(FlintDataType.deserialize(boundedKeywordMapping))
    val supplementaryCharacters = new String(Character.toChars(0x1f600)) * 2

    assert(compiler.compileOpt(EqualTo("city", "Berlin").toV2).isEmpty)
    assert(compiler.compileOpt(Not(EqualTo("city", "Berlin")).toV2).isEmpty)
    assert(compiler.compileOpt(EqualTo("city", supplementaryCharacters).toV2).isEmpty)
  }

  test("decline text equality at the current keyword limit because older values can be missing") {
    val compiler = FlintQueryCompiler(FlintDataType.deserialize(boundedKeywordMapping))

    assert(compiler.compileOpt(EqualTo("city", "BER").toV2).isEmpty)
  }

  test("decline equality on a normalized keyword subfield") {
    val schema =
      FlintDataType.deserialize("""{"properties":{"city":{"type":"text","fields":{"raw":{
        |  "type":"keyword","normalizer":"fold_case"
        |}}}}}""".stripMargin)
    assert(FlintQueryCompiler(schema).compileOpt(EqualTo("city", "Berlin").toV2).isEmpty)
  }

  test("use the index mapping when a caller-supplied schema omits keyword restrictions") {
    val logical = StructType(Seq(StructField("city", StringType)))
    val physical = FlintDataType.deserialize(
      """{"properties":{"city":{"type":"keyword","normalizer":"fold_case"}}}""")

    val compiler = FlintQueryCompiler(logical, Seq(Some(physical)))
    assert(compiler.compileOpt(EqualTo("city", "Berlin").toV2).isEmpty)
  }

  test("text equality needs the same eligible keyword subfield in every index") {
    val schema = FlintDataType.deserialize(unboundedKeywordMapping)
    val otherSubfield =
      FlintDataType.deserialize(unboundedKeywordMapping.replace("\"raw\"", "\"exact\""))
    val restricted = FlintDataType.deserialize(boundedKeywordMapping)
    val otherFieldType = StructType(Seq(StructField("city", StringType)))
    val equal = EqualTo("city", "BER")

    val matching = FlintQueryCompiler(schema, Seq(Some(schema), Some(schema)))
    assert(matching.compileOpt(equal.toV2).nonEmpty)

    Seq(None, Some(otherSubfield), Some(otherFieldType), Some(restricted), Some(StructType(Nil)))
      .foreach { otherIndex =>
        val compiler = FlintQueryCompiler(schema, Seq(Some(schema), otherIndex))
        assert(compiler.compileOpt(equal.toV2).isEmpty)
        assert(compiler.compileOpt(Not(equal).toV2).isEmpty)
      }
  }

  test("apply the keyword subfield limit to text inside an object") {
    val schema = FlintDataType.deserialize("""{"properties":{"address":{"properties":{
        |  "city":{"type":"text","fields":{"raw":{"type":"keyword"}}}
        |}}}}""".stripMargin)
    val compiler = FlintQueryCompiler(schema)

    assertResult("""{"term":{"address.city.raw":{"value":"BER"}}}""")(
      compiler.compile(EqualTo("address.city", "BER").toV2))
  }

  test("compile text field without keyword subfield should return empty") {
    val schema = StructType(
      Seq(
        StructField(
          "aText",
          StringType,
          nullable = true,
          new MetadataBuilder().withTextField.build())))

    val query = FlintQueryCompiler(schema).compile(EqualTo("aText", "text").toV2)
    assertResult("")(query)
  }

  test("Bug fix, https://github.com/opensearch-project/opensearch-spark/issues/1056") {
    val schema = StructType(
      Seq(
        StructField(
          "aText",
          StringType,
          nullable = true,
          new MetadataBuilder().withTextField.build())))

    val query = FlintQueryCompiler(schema).compile(Not(EqualTo("aText", "text")).toV2)
    assertResult("")(query)
  }

  protected def schema(): StructType = {
    StructType(
      Seq(
        StructField("aString", StringType, nullable = true),
        StructField("aInt", IntegerType, nullable = true),
        StructField(
          "aText",
          StringType,
          nullable = true,
          new MetadataBuilder().putString("osType", "text").build())))
  }
}
