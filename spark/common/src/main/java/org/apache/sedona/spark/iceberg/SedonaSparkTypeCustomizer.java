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
package org.apache.sedona.spark.iceberg;

import org.apache.iceberg.spark.SparkTypeCustomizer;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.sedona.sql.iceberg.AddGeometryFieldMetadata;
import org.apache.spark.sql.sedona_sql.UDT.GeographyUDT;
import org.apache.spark.sql.sedona_sql.UDT.GeometryUDT;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.UserDefinedType;

/**
 * Sedona implementation of Iceberg's {@link SparkTypeCustomizer} SPI.
 *
 * <p>Maps Iceberg GEOMETRY/GEOGRAPHY types to Sedona's UDTs, enabling Sedona spatial functions
 * (ST_AsText, ST_Contains, etc.) to work directly on Iceberg table columns.
 *
 * <p>Registered via META-INF/services/org.apache.iceberg.spark.SparkTypeCustomizer.
 */
public class SedonaSparkTypeCustomizer implements SparkTypeCustomizer {

  private static final GeometryUDT GEOMETRY_UDT = new GeometryUDT();
  private static final GeographyUDT GEOGRAPHY_UDT = new GeographyUDT();

  @Override
  public DataType toSparkType(Type.PrimitiveType icebergType) {
    switch (icebergType.typeId()) {
      case GEOMETRY:
        return GEOMETRY_UDT;
      case GEOGRAPHY:
        return GEOGRAPHY_UDT;
      default:
        return null;
    }
  }

  @Override
  public Type toIcebergType(UserDefinedType<?> sparkUdt) {
    if (sparkUdt instanceof GeometryUDT) {
      return Types.GeometryType.crs84();
    } else if (sparkUdt instanceof GeographyUDT) {
      return Types.GeographyType.crs84();
    }

    return null;
  }

  @Override
  public Type toIcebergType(StructField field) {
    if (field.metadata().contains(AddGeometryFieldMetadata.GEOGRAPHY_METADATA_KEY())
        && field.metadata().getBoolean(AddGeometryFieldMetadata.GEOGRAPHY_METADATA_KEY())) {
      return Types.GeographyType.crs84();
    }
    if (field.metadata().contains(AddGeometryFieldMetadata.GEOMETRY_METADATA_KEY())
        && field.metadata().getBoolean(AddGeometryFieldMetadata.GEOMETRY_METADATA_KEY())) {
      return Types.GeometryType.crs84();
    }

    return null;
  }
}
