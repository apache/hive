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

package org.apache.iceberg.rest;

import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.credential.VendedCredentialProvider;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIO;

/**
 * Exposes tables to REST clients under locations that differ from the stored ones, for instance when the storage is
 * reached through a gateway that uses another scheme or path layout.
 *
 * <p>This is an optional interface of a {@link VendedCredentialProvider}. It applies to the tables whose stored
 * location the provider {@link VendedCredentialProvider#supports supports}; the REST catalog then:
 * <ul>
 *   <li>returns {@link #translate translated} metadata, whether or not credentials were requested, and never the
 *   stored metadata: if the translation fails, so does the request;</li>
 *   <li>vends credentials from the stored metadata, capped to read access, and maps the prefix of each vended
 *   credential with {@link #toClientLocation}.</li>
 * </ul>
 *
 * <p>The REST catalog does not rewrite files: when the translation changes the layout of paths, not only their
 * scheme, the translated metadata must point to manifest lists and manifests whose paths are in client form too,
 * for instance a translated copy of the metadata tree.
 */
@InterfaceStability.Unstable
public interface ClientLocationTranslator {
  /**
   * Translates the metadata of a table into its client-facing view.
   *
   * <p>This is called on behalf of the authenticated caller, who may not be allowed to write where the table is
   * stored; a translator that writes files must do so under its own identity. It may be called concurrently and
   * repeatedly for the same metadata, so any file or resource it creates must be created idempotently.
   *
   * @param identifier the table identifier
   * @param stored the stored metadata, without its historical snapshots when the client asked for the referenced
   *     snapshots only
   * @param io the file IO of the table
   * @return metadata with the same table UUID whose locations are in client form: its location is
   *     {@link #toClientLocation} of the stored one and its metadata file location is under it. Exception messages
   *     are not returned to the client, since they may name stored locations.
   */
  TableMetadata translate(TableIdentifier identifier, TableMetadata stored, FileIO io);

  /**
   * Translates a stored location into its client-facing form.
   *
   * @param storedLocation a location in stored form, such as the prefix of a vended credential
   * @return the location in client form
   */
  Path toClientLocation(Path storedLocation);
}
