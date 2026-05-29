/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may   not use this file except in compliance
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

import org.apache.spark.sql.catalyst.plans.logical.{CreateTable, LogicalPlan, ReplaceTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.sedona_sql.UDT.{GeographyUDT, GeometryUDT}
import org.apache.spark.sql.types._

/**
 * Catalyst rule that marks GeometryUDT/GeographyUDT fields with metadata before they are
 * converted to BinaryType by Spark's V2 catalog path. This metadata is then read by Iceberg's
 * SparkTypeCustomizer SPI to restore the correct Iceberg type (GEOMETRY/GEOGRAPHY).
 */
object AddGeometryFieldMetadata extends Rule[LogicalPlan] {

  val GEOMETRY_METADATA_KEY = "sedona.geometry"
  val GEOGRAPHY_METADATA_KEY = "sedona.geography"

  override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperatorsDown {
    case c: CreateTable if hasGeometryFields(c.tableSchema) =>
      c.copy(tableSchema = addMetadata(c.tableSchema))
    case r: ReplaceTable if hasGeometryFields(r.tableSchema) =>
      r.copy(tableSchema = addMetadata(r.tableSchema))
    case other => other
  }

  private def hasGeometryFields(schema: StructType): Boolean = {
    schema.fields.exists(isGeometryField)
  }

  private def isGeometryField(field: StructField): Boolean = field.dataType match {
    case _: GeometryUDT | _: GeographyUDT => true
    case st: StructType => st.fields.exists(isGeometryField)
    case ArrayType(st: StructType, _) => st.fields.exists(isGeometryField)
    case MapType(_, vt: StructType, _) => vt.fields.exists(isGeometryField)
    case _ => false
  }

  /** Visible for testing. */
  private[iceberg] def testAddMetadata(schema: StructType): StructType = addMetadata(schema)

  private def addMetadata(schema: StructType): StructType = {
    StructType(schema.fields.map(addFieldMetadata))
  }

  private def addFieldMetadata(field: StructField): StructField = {
    field.dataType match {
      case _: GeometryUDT =>
        val newMetadata = new MetadataBuilder()
          .withMetadata(field.metadata)
          .putBoolean(GEOMETRY_METADATA_KEY, true)
          .build()
        field.copy(metadata = newMetadata)
      case _: GeographyUDT =>
        val newMetadata = new MetadataBuilder()
          .withMetadata(field.metadata)
          .putBoolean(GEOGRAPHY_METADATA_KEY, true)
          .build()
        field.copy(metadata = newMetadata)
      case st: StructType =>
        field.copy(dataType = StructType(st.fields.map(addFieldMetadata)))
      case ArrayType(st: StructType, nullable) =>
        field.copy(dataType = ArrayType(StructType(st.fields.map(addFieldMetadata)), nullable))
      case MapType(kt, vt: StructType, nullable) =>
        field.copy(dataType = MapType(kt, StructType(vt.fields.map(addFieldMetadata)), nullable))
      case _ => field
    }
  }
}
