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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.model.MTable;
import org.apache.hadoop.hive.metastore.utils.MetaStoreServerUtils;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// This class validates the Table fields and creates a mapping to the JDO Column names. When DirectSQL is implemented
// this class should be integrated with the PartitionProjectionEvaluator class. The PartitionProjectionEvaluator class
// should be converted to a tempalte that works for both partition and tables.
public class TableFields {
    // this map stores all the single valued fields in the table class and maps them to the corresponding
    // single-valued fields from the MTable class. This map is used to parse the given table fields.
    private static final ImmutableMap<String, String> allSingleValuedFields = new ImmutableMap.Builder<String, String>()
            .put("id", "id")
            .put("tableName", "tableName")
            .put("dbName", "database.name")
            .put("owner", "owner")
            .put("ownerType", "ownerType")
            .put("createTime", "createTime")
            .put("lastAccessTime", "lastAccessTime")
            .put("retention", "retention")
            .put("sd.location", "sd.location")
            .put("sd.inputFormat", "sd.inputFormat")
            .put("sd.outputFormat", "sd.outputFormat")
            .put("sd.compressed", "sd.isCompressed")
            .put("sd.numBuckets", "sd.numBuckets")
            .put("sd.serdeInfo.name", "sd.serDeInfo.name")
            .put("sd.serdeInfo.serializationLib", "sd.serDeInfo.serializationLib")
            .put("sd.serdeInfo.description", "sd.serDeInfo.description")
            .put("sd.serdeInfo.serializerClass", "sd.serDeInfo.serializerClass")
            .put("sd.serdeInfo.deserializerClass", "sd.serDeInfo.deserializerClass")
            .put("sd.serdeInfo.serdeType", "sd.serDeInfo.serdeType")
            .put("sd.storedAsSubDirectories", "isStoredAsSubDirectories")
            .put("viewOriginalText", "viewOriginalText")
            .put("viewExpandedText", "viewExpandedText")
            .put("rewriteEnabled", "rewriteEnabled")
            .put("tableType", "tableType")
            .put("writeId", "writeId")
            .build();

    private static final ImmutableSet<String> allMultiValuedFields = new ImmutableSet.Builder<String>()
            .add("values")
            .add("sd.cols.name")
            .add("sd.cols.type")
            .add("sd.cols.comment")
            .add("sd.serdeInfo.parameters")
            .add("sd.bucketCols")
            .add("sd.sortCols.col")
            .add("sd.sortCols.order")
            .add("sd.parameters")
            .add("sd.skewedInfo.skewedColNames")
            .add("sd.skewedInfo.skewedColValues")
            .add("sd.skewedInfo.skewedColValueLocationMaps")
            .add("partitionKeys.name")
            .add("partitionKeys.type")
            .add("partitionKeys.comment")
            .add("parameters")
            .build();

    private static final ImmutableSet<String> allFields = new ImmutableSet.Builder<String>()
            .addAll(allSingleValuedFields.keySet())
            .addAll(allMultiValuedFields)
            .build();

    /**
     * Prefix of a single table parameter projection field: {@code parameters.<key>} projects only the
     * value of the {@code <key>} table parameter, instead of the whole (multi-valued) parameters map.
     */
    public static final String PARAMETER_FIELD_PREFIX = "parameters.";
    /**
     * Prefix of the {@link MetaException} message raised for an invalid projection field; clients can
     * detect a server that does not support a projection field through it.
     */
    public static final String INVALID_FIELDS_MESSAGE = "Invalid table fields in the projection spec";
    // The parameter keys allowed in a projection field; the key is embedded in the JDOQL result clause.
    private static final Pattern PARAMETER_KEY = Pattern.compile("[A-Za-z0-9_.:\\-]+");
    // The JDOQL result expression of a single table parameter: parameters.get("<key>").
    private static final Pattern PARAMETER_MFIELD = Pattern.compile("parameters\\.get\\(\"(.+)\"\\)");

    /**
     * Returns the parameter key of a {@code parameters.<key>} projection field.
     * @param field the projection field
     * @return the parameter key, or null if the field is not a valid single parameter field
     */
    private static String parameterKey(String field) {
        if (field != null && field.startsWith(PARAMETER_FIELD_PREFIX)) {
            String key = field.substring(PARAMETER_FIELD_PREFIX.length());
            if (PARAMETER_KEY.matcher(key).matches()) {
                return key;
            }
        }
        return null;
    }

    /**
     * Returns the projection field of a single table parameter.
     * @param key the parameter key
     * @return the {@code parameters.<key>} projection field
     * @throws IllegalArgumentException if the key is null or contains characters other than letters,
     *     digits and {@code _ . : -}
     */
    public static String parameterField(String key) {
        if (key == null || !PARAMETER_KEY.matcher(key).matches()) {
            throw new IllegalArgumentException("Invalid table parameter key in projection: " + key);
        }
        return PARAMETER_FIELD_PREFIX + key;
    }

    /**
     * Sets a projected value on a partially filled MTable.
     * <p>A single table parameter (see {@link #PARAMETER_FIELD_PREFIX}) is put into the table parameters map,
     * which is created when needed so that it is never null for such a projection; any other field is set
     * as a nested property.</p>
     * @param mtable the table being filled
     * @param mFieldName the JDO field name, as returned by {@link #getMFieldNames(List)}
     * @param value the projected value
     * @throws MetaException if the field cannot be set
     */
    public static void setProjectedField(MTable mtable, String mFieldName, Object value) throws MetaException {
        Matcher matcher = PARAMETER_MFIELD.matcher(mFieldName);
        if (matcher.matches()) {
            Map<String, String> parameters = mtable.getParameters();
            if (parameters == null) {
                parameters = new HashMap<>();
                mtable.setParameters(parameters);
            }
            if (value != null) {
                parameters.put(matcher.group(1), value.toString());
            }
        } else {
            MetaStoreServerUtils.setNestedProperty(mtable, mFieldName, value, true);
        }
    }

    private static void validate(Collection<String> projectionFields) throws MetaException {
        Set<String> verify = new HashSet<>(projectionFields);
        verify.removeAll(allFields);
        verify.removeIf(field -> parameterKey(field) != null);
        if (verify.size() > 0) {
            throw new MetaException(INVALID_FIELDS_MESSAGE + Arrays
                    .toString(verify.toArray(new String[verify.size()])));
        }
    }

    /**
     * Given a list of table fields, checks if all the fields requested are single-valued. If all
     * the fields are single-valued returns list of equivalent MTable fieldnames
     * which can be used in the setResult clause of a JDO query
     *
     * @param fields of tableFields in the projection
     * @return List of JDO field names which can be used in setResult clause
     * of a JDO query. Returns null if input fields cannot be used in a setResult clause
     */
    public static List<String> getMFieldNames(List<String> fields)
            throws MetaException {
        return getMFieldNames(fields, false);
    }

    /**
     * Same as {@link #getMFieldNames(List)}, aware of how null parameter values are reported.
     * <p>A single parameter projection ({@code parameters.<key>}) cannot tell an absent key from a
     * key whose value is stored as SQL NULL. Both are reported as absent, as when the whole
     * parameters map is fetched and null values are trimmed. When null values must instead be
     * reported as empty strings ({@code metastore.orm.retrieveMapNullsAsEmptyStrings}), a projection
     * with a parameter field is not translated, so the whole table is fetched.</p>
     *
     * @param fields of tableFields in the projection
     * @param mapNullsAsEmptyStrings whether null parameter values are reported as empty strings
     * @return List of JDO field names which can be used in setResult clause
     * of a JDO query. Returns null if input fields cannot be used in a setResult clause
     */
    public static List<String> getMFieldNames(List<String> fields, boolean mapNullsAsEmptyStrings)
            throws MetaException {
        // if there are no fields requested, it means all the fields are requested which include
        // multi-valued fields.
        if (fields == null || fields.isEmpty()) {
            return null;
        }
        // throw exception if there are invalid field names
        validate(fields);
        // else, check if all the fields are single-valued. In case there are multi-valued fields requested
        // return null since setResult in JDO doesn't support multi-valued fields
        List<String> jdoFields = new ArrayList<>(fields.size());
        for (String field : fields) {
            String jdoField = allSingleValuedFields.get(field);
            if (jdoField == null) {
                String key = parameterKey(field);
                if (key == null || mapNullsAsEmptyStrings) {
                    // a multi-valued field, or a parameter whose null value must be reported
                    return null;
                }
                jdoField = "parameters.get(\"" + key + "\")";
            }
            jdoFields.add(jdoField);
        }
        return jdoFields;
    }
}
