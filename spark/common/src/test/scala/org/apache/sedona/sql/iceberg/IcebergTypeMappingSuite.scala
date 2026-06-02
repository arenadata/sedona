/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.sedona.sql.iceberg

import org.apache.iceberg.types.Types
import org.apache.sedona.spark.iceberg.SedonaSparkTypeCustomizer
import org.apache.spark.sql.catalyst.plans.logical.CreateTable
import org.apache.spark.sql.sedona_sql.UDT.{GeographyUDT, GeometryUDT}
import org.apache.spark.sql.types._
import org.scalatest.FunSpec

class IcebergTypeMappingSuite extends FunSpec {

  val customizer = new SedonaSparkTypeCustomizer()

  describe("SedonaSparkTypeCustomizer.toSparkType") {
    it("should map GEOMETRY to GeometryUDT") {
      val result = customizer.toSparkType(Types.GeometryType.crs84())
      assert(result.isInstanceOf[GeometryUDT])
    }

    it("should map GEOGRAPHY to GeographyUDT") {
      val result = customizer.toSparkType(Types.GeographyType.crs84())
      assert(result.isInstanceOf[GeographyUDT])
    }

    it("should return null for non-geometry types") {
      assert(customizer.toSparkType(Types.BinaryType.get()) == null)
      assert(customizer.toSparkType(Types.StringType.get()) == null)
      assert(customizer.toSparkType(Types.IntegerType.get()) == null)
    }
  }

  describe("SedonaSparkTypeCustomizer.toIcebergType(UserDefinedType)") {
    it("should map GeometryUDT to GeometryType") {
      val result = customizer.toIcebergType(new GeometryUDT())
      assert(result == Types.GeometryType.crs84())
    }

    it("should map GeographyUDT to GeographyType") {
      val result = customizer.toIcebergType(new GeographyUDT())
      assert(result == Types.GeographyType.crs84())
    }
  }

  describe("SedonaSparkTypeCustomizer.toIcebergType(StructField)") {
    it("should recognize sedona.geometry metadata") {
      val metadata = new MetadataBuilder().putBoolean("sedona.geometry", true).build()
      val field = StructField("geom", BinaryType, nullable = true, metadata = metadata)
      val result = customizer.toIcebergType(field)
      assert(result == Types.GeometryType.crs84())
    }

    it("should recognize sedona.geography metadata") {
      val metadata = new MetadataBuilder().putBoolean("sedona.geography", true).build()
      val field = StructField("geog", BinaryType, nullable = true, metadata = metadata)
      val result = customizer.toIcebergType(field)
      assert(result == Types.GeographyType.crs84())
    }

    it("should return null for fields without geometry metadata") {
      val field = StructField("data", BinaryType, nullable = true)
      assert(customizer.toIcebergType(field) == null)
    }

    it("should prefer geography over geometry when both present") {
      val metadata = new MetadataBuilder()
        .putBoolean("sedona.geometry", true)
        .putBoolean("sedona.geography", true)
        .build()
      val field = StructField("geog", BinaryType, nullable = true, metadata = metadata)
      val result = customizer.toIcebergType(field)
      assert(result == Types.GeographyType.crs84())
    }
  }

  describe("AddGeometryFieldMetadata") {
    it("should add metadata to GeometryUDT fields") {
      val schema =
        StructType(Seq(StructField("id", IntegerType), StructField("geom", new GeometryUDT())))
      val result = AddGeometryFieldMetadata.testAddMetadata(schema)
      assert(!result.apply("id").metadata.contains("sedona.geometry"))
      assert(result.apply("geom").metadata.getBoolean("sedona.geometry"))
    }

    it("should add metadata to GeographyUDT fields") {
      val schema = StructType(Seq(StructField("geog", new GeographyUDT())))
      val result = AddGeometryFieldMetadata.testAddMetadata(schema)
      assert(result.apply("geog").metadata.getBoolean("sedona.geography"))
    }

    it("should handle nested struct with geometry") {
      val schema = StructType(
        Seq(StructField("nested", StructType(Seq(StructField("geom", new GeometryUDT()))))))
      val result = AddGeometryFieldMetadata.testAddMetadata(schema)
      val nestedSchema = result.apply("nested").dataType.asInstanceOf[StructType]
      assert(nestedSchema.apply("geom").metadata.getBoolean("sedona.geometry"))
    }

    it("should handle array of struct with geometry") {
      val schema = StructType(
        Seq(
          StructField("arr", ArrayType(StructType(Seq(StructField("geom", new GeometryUDT())))))))
      val result = AddGeometryFieldMetadata.testAddMetadata(schema)
      val arrayElem =
        result.apply("arr").dataType.asInstanceOf[ArrayType].elementType.asInstanceOf[StructType]
      assert(arrayElem.apply("geom").metadata.getBoolean("sedona.geometry"))
    }

    it("should not modify schema without geometry fields") {
      val schema =
        StructType(Seq(StructField("id", IntegerType), StructField("data", StringType)))
      val result = AddGeometryFieldMetadata.testAddMetadata(schema)
      assert(result == schema)
    }

    it("should be idempotent") {
      val schema = StructType(Seq(StructField("geom", new GeometryUDT())))
      val first = AddGeometryFieldMetadata.testAddMetadata(schema)
      val second = AddGeometryFieldMetadata.testAddMetadata(first)
      assert(first("geom").metadata == second("geom").metadata)
    }
  }
}
