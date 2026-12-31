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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hadoop.hive.metastore;

import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.hive.metastore.api.Catalog;

/**
 * Utilities for catalog metadata. Catalog names and types are independent: the built-in default
 * catalog is named {@code hive} and has type {@link CatalogType#HIVE}. Both local catalogs and
 * external Hive catalogs use {@link CatalogType#HIVE}; an external catalog is identified by its
 * lack of a local warehouse location.
 */
public class CatalogUtil {
    public static final String TYPE = "type";

    public enum CatalogType {
        /** Hive catalog, used by both local catalogs and external Hive catalogs. */
        HIVE,
        /** External catalog backed by a JDBC data source. */
        JDBC;

        public String getValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** Property prefix shared by JDBC catalogs and tables using the JDBC storage handler. */
    public static final String JDBC_PROPERTY_PREFIX = "hive.sql";
    public static final String JDBC_DATABASE_TYPE = JDBC_PROPERTY_PREFIX + ".database.type";
    public static final String JDBC_URL = JDBC_PROPERTY_PREFIX + ".jdbc.url";
    public static final String JDBC_DRIVER_CLASS = JDBC_PROPERTY_PREFIX + ".jdbc.driver";
    public static final String JDBC_USERNAME = JDBC_PROPERTY_PREFIX + ".dbcp.username";
    public static final String JDBC_PASSWORD = JDBC_PROPERTY_PREFIX + ".dbcp.password";

    private static final Set<String> JDBC_REQUIRED_PROPERTIES =
        Set.of(JDBC_DATABASE_TYPE, JDBC_URL, JDBC_DRIVER_CLASS);

    /** Default catalog type when none is specified. */
    public static final String DEFAULT_TYPE = CatalogType.HIVE.getValue();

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
     * @return normalized catalog type in lowercase, or hive if not specified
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
     * Parse a catalog type, defaulting to hive when it is not specified.
     * @param type catalog type (case-insensitive)
     * @return parsed catalog type
     * @throws IllegalArgumentException if the catalog type is invalid
     */
    public static CatalogType getCatalogType(String type) {
        return CatalogType.valueOf(normalizeCatalogType(type).toUpperCase(Locale.ROOT));
    }

    /**
     * Return the type of the given catalog. Catalogs without an explicit type use hive; the type
     * is read from catalog parameters rather than inferred from the catalog name.
     * @param catalog catalog metadata
     * @return parsed catalog type
     * @throws IllegalArgumentException if the catalog contains an invalid type
     */
    public static CatalogType getCatalogType(Catalog catalog) {
        Map<String, String> parameters = catalog == null ? null : catalog.getParameters();
        return getCatalogType(parameters == null ? null : parameters.get(TYPE));
    }

    /**
     * Return whether a catalog is external. External catalogs have no local warehouse location;
     * JDBC catalogs are always external.
     * @param catalog catalog metadata
     * @return true if the catalog is external
     * @throws IllegalArgumentException if the catalog contains an invalid type
     */
    public static boolean isExternalCatalog(Catalog catalog) {
        if (catalog == null) {
            return false;
        }
        return isExternalCatalog(getCatalogType(catalog), catalog.getLocationUri());
    }

    /**
     * Return whether a catalog with the given type and location is external.
     * @param catalogType parsed catalog type
     * @param locationUri catalog location
     * @return true if the catalog is external
     */
    public static boolean isExternalCatalog(CatalogType catalogType, String locationUri) {
        return catalogType == CatalogType.JDBC || !hasLocation(locationUri);
    }

    /**
     * Validate the persisted location invariant for a catalog. JDBC catalogs are external and
     * must not have a location; Hive catalogs may have a location (local) or none (external).
     * @param type catalog type (case-insensitive)
     * @param locationUri catalog location
     * @throws IllegalArgumentException if the location does not match the catalog type
     */
    public static void validateCatalogLocation(String type, String locationUri) {
        CatalogType catalogType = getCatalogType(type);
        if (catalogType == CatalogType.JDBC && hasLocation(locationUri)) {
            throw new IllegalArgumentException("A jdbc catalog does not support a location");
        }
    }

    /**
     * Validate a CREATE CATALOG definition. Non-external catalogs must be local Hive catalogs
     * with a location. External catalogs must not specify a location and may be Hive or JDBC.
     * @param type catalog type (case-insensitive)
     * @param external whether EXTERNAL was specified
     * @param locationUri catalog location
     * @throws IllegalArgumentException if the definition does not match the external flag
     */
    public static void validateCatalogLocation(String type, boolean external, String locationUri) {
        CatalogType catalogType = getCatalogType(type);
        boolean hasLocation = hasLocation(locationUri);
        if (external) {
            if (hasLocation) {
                throw new IllegalArgumentException("An external catalog does not support a location");
            }
            return;
        }
        if (catalogType != CatalogType.HIVE) {
            throw new IllegalArgumentException("A " + catalogType.getValue()
                + " catalog must be created with EXTERNAL");
        }
        if (!hasLocation) {
            throw new IllegalArgumentException("A catalog requires a location; use CREATE EXTERNAL CATALOG "
                + "to create an external catalog");
        }
    }

    private static boolean hasLocation(String locationUri) {
        return locationUri != null && !locationUri.trim().isEmpty();
    }

    /**
     * Validate the properties of a JDBC catalog.
     * @param parameters catalog properties
     * @throws IllegalArgumentException if a required property is missing or unrecognized
     */
    public static void validateJdbcCatalogProperties(Map<String, String> parameters) {
        if (parameters == null) {
            throw new IllegalArgumentException("A jdbc catalog requires properties");
        }
        for (String property : JDBC_REQUIRED_PROPERTIES) {
            if (parameters.get(property) == null || parameters.get(property).trim().isEmpty()) {
                throw new IllegalArgumentException("A jdbc catalog requires property " + property);
            }
        }
        if (!"MYSQL".equalsIgnoreCase(parameters.get(JDBC_DATABASE_TYPE))) {
            throw new IllegalArgumentException("Only MYSQL is supported as " + JDBC_DATABASE_TYPE
                + " for a jdbc catalog, got " + parameters.get(JDBC_DATABASE_TYPE));
        }
    }
}
