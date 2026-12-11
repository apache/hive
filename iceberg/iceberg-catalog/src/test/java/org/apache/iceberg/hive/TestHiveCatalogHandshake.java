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

package org.apache.iceberg.hive;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.hive.HiveCatalogHandshake.Capability;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TestHiveCatalogHandshake {
  private static final Set<Capability> ALL = EnumSet.allOf(Capability.class);

  @Test
  void signedNonceProves() {
    String nonce = HiveCatalogHandshake.newNonce();
    Map<String, String> answer = HiveCatalogHandshake.newSigner(ALL).answer(nonce);
    assertThat(HiveCatalogHandshake.verify(nonce, answer)).isEqualTo(ALL);
  }

  @Test
  void onlyListedAreProven() {
    String nonce = HiveCatalogHandshake.newNonce();
    Map<String, String> answer =
        HiveCatalogHandshake.newSigner(EnumSet.of(Capability.VIEW_AUTHORIZATION)).answer(nonce);
    assertThat(HiveCatalogHandshake.verify(nonce, answer)).containsExactly(Capability.VIEW_AUTHORIZATION);
  }

  /** A capability list altered after signing, e.g. adding one the server does not enforce, does not verify. */
  @Test
  void tamperedListFails() {
    String nonce = HiveCatalogHandshake.newNonce();
    Map<String, String> answer =
        Maps.newHashMap(HiveCatalogHandshake.newSigner(EnumSet.of(Capability.VIEW_AUTHORIZATION)).answer(nonce));
    answer.put(HiveCatalogHandshake.CAPABILITIES_PROPERTY, "owner,view-authorization");
    assertThat(HiveCatalogHandshake.verify(nonce, answer)).isEmpty();
  }

  @Test
  void missingAnswerProvesNothing() {
    String nonce = HiveCatalogHandshake.newNonce();
    assertThat(HiveCatalogHandshake.verify(nonce, Map.of())).isEmpty();
    assertThat(HiveCatalogHandshake.verify(nonce, null)).isEmpty();
  }

  /** An answer copied from another connection, e.g. into the config of another catalog, does not verify. */
  @Test
  void replayedAnswerDoesNotVerify() {
    Map<String, String> copied = HiveCatalogHandshake.newSigner(ALL).answer(HiveCatalogHandshake.newNonce());
    assertThat(HiveCatalogHandshake.verify(HiveCatalogHandshake.newNonce(), copied)).isEmpty();
  }

  /** A public key paired with a signature made by another key does not verify. */
  @Test
  void otherKeyFails() {
    String nonce = HiveCatalogHandshake.newNonce();
    Map<String, String> answer = Maps.newHashMap(HiveCatalogHandshake.newSigner(ALL).answer(nonce));
    answer.put(HiveCatalogHandshake.PUBLIC_KEY_PROPERTY,
        HiveCatalogHandshake.newSigner(ALL).answer(nonce).get(HiveCatalogHandshake.PUBLIC_KEY_PROPERTY));
    assertThat(HiveCatalogHandshake.verify(nonce, answer)).isEmpty();
  }

  @Test
  void malformedAnswerProvesNothing() {
    String nonce = HiveCatalogHandshake.newNonce();
    assertThat(HiveCatalogHandshake.verify(nonce, Map.of(
        HiveCatalogHandshake.PUBLIC_KEY_PROPERTY, "not base64!",
        HiveCatalogHandshake.CAPABILITIES_PROPERTY, "view-authorization,owner",
        HiveCatalogHandshake.SIGNATURE_PROPERTY, "true"))).isEmpty();
  }

  /** A catalog that could not generate its key pair answers no nonce, rather than failing. */
  @Test
  void signerWithoutKeyAnswersNothing() {
    assertThat(new HiveCatalogHandshake.Signer(null, ALL).answer(HiveCatalogHandshake.newNonce())).isEmpty();
  }

  @Test
  void invalidNonceIsNotAnswered() {
    HiveCatalogHandshake.Signer signer = HiveCatalogHandshake.newSigner(ALL);
    assertThat(signer.answer(null)).isEmpty();
    assertThat(signer.answer("short")).isEmpty();
    assertThat(signer.answer("not base64!")).isEmpty();
  }
}
