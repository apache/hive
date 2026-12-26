/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hive.metastore;

import java.util.Locale;
import java.util.Map;

import org.apache.hadoop.hive.metastore.api.Catalog;

/**
 * Utilities for catalog metadata. Catalog names and types are independent: the built-in default
 * catalog is named {@code hive} and has type {@link CatalogType#NATIVE}, while
 * {@link CatalogType#HIVE} is reserved for external catalogs backed by a remote Hive Metastore.
 */
public class CatalogUtil {
    public static final String TYPE = "type";

    public enum CatalogType {
        /** Local Hive Metastore catalog with an HDFS-backed location; the default type. */
        NATIVE,
        /** External catalog backed by a remote Hive Metastore. */
        HIVE,
        /** External catalog backed by a JDBC data source. */
        JDBC;

        public String getValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** Default catalog type when none is specified. */
    public static final String DEFAULT_TYPE = CatalogType.NATIVE.getValue();

    /**
     * Check if the given catalog type is valid.
     * @param type catalog type (case-insensitive)
     * @return true if valid, false otherwise
     */
    public static boolean isValidCatalogType(String type) {
        if (type == null || type.trim().isEmpty()) {
            return false;
        }
        try {
            CatalogType.valueOf(type.trim().toUpperCase(Locale.ROOT));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Normalize catalog type to standard lowercase format.
     * @param type catalog type (case-insensitive)
     * @return normalized catalog type in lowercase, or native if not specified
     * @throws IllegalArgumentException if the catalog type is invalid
     */
    public static String normalizeCatalogType(String type) {
        if (type == null || type.trim().isEmpty()) {
            return DEFAULT_TYPE;
        }
        if (!isValidCatalogType(type)) {
            throw new IllegalArgumentException("Invalid catalog type: " + type);
        }
        return type.trim().toLowerCase(Locale.ROOT);
    }

    /**
     * Parse a catalog type, defaulting to native when it is not specified.
     * @param type catalog type (case-insensitive)
     * @return parsed catalog type
     * @throws IllegalArgumentException if the catalog type is invalid
     */
    public static CatalogType getCatalogType(String type) {
        return CatalogType.valueOf(normalizeCatalogType(type).toUpperCase(Locale.ROOT));
    }

    /**
     * Return the type of the given catalog. Catalogs without an explicit type are native; the type
     * is read from catalog parameters rather than inferred from the catalog name.
     * @param catalog catalog metadata
     * @return parsed catalog type
     * @throws IllegalArgumentException if the catalog contains an invalid type
     */
    public static CatalogType getCatalogType(Catalog catalog) {
        Map<String, String> parameters = catalog == null ? null : catalog.getParameters();
        return getCatalogType(parameters == null ? null : parameters.get(TYPE));
    }

    public static boolean isNativeCatalog(Catalog catalog) {
        return getCatalogType(catalog) == CatalogType.NATIVE;
    }

    public static boolean isNativeCatalogType(String type) {
        return getCatalogType(type) == CatalogType.NATIVE;
    }

    /**
     * Validate that the catalog location matches the catalog type. Native catalogs require a
     * location; non-native catalogs must not specify one.
     * @param type catalog type (case-insensitive)
     * @param locationUri catalog location
     * @throws IllegalArgumentException if the location does not match the catalog type
     */
    public static void validateCatalogLocation(String type, String locationUri) {
        CatalogType catalogType = getCatalogType(type);
        boolean hasLocation = locationUri != null && !locationUri.trim().isEmpty();
        if (catalogType == CatalogType.NATIVE && !hasLocation) {
            throw new IllegalArgumentException("Catalog type defaults to 'native', which requires a location; " +
                "specify LOCATION or set type to 'hive' or 'jdbc'.");
        }
        if (catalogType != CatalogType.NATIVE && hasLocation) {
            throw new IllegalArgumentException("A " + catalogType.getValue() + " catalog does not support a location");
        }
    }
}

