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

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handshake through which an Iceberg REST catalog proves to {@code HiveRESTCatalogClient} which {@link Capability
 * capabilities} it enforces: which view properties it computes from HMS rather than storing what clients write.
 * The client trusts such a property only from a catalog that proved the matching capability.
 *
 * <p>The proof rides on the {@code GET /v1/config} call every Iceberg REST client makes when it connects. The client
 * sends a fresh random nonce in the {@link #NONCE_HEADER} request header (through the {@link #NONCE_PROPERTY}
 * catalog property, which the Iceberg client sends as a header). A catalog implementing the handshake signs the
 * nonce together with the list of capabilities it enforces, with a key pair generated in memory at startup, and
 * returns the list, the signature and its public key as config overrides. The client verifies the signature against
 * the nonce it sent.</p>
 *
 * <p>A fixed value in the config response would prove nothing: any client can read it from the HMS REST catalog,
 * and anyone able to set config properties of another catalog could copy it there. A signature over a nonce chosen
 * for this connection can only be produced by a server that runs the signing code; static data cannot answer it.
 * Signing the capability list with the nonce binds the list to that server. Any HMS instance can answer, so no key
 * is shared or stored.</p>
 *
 * <p>The capabilities are explicit rather than a single "this is HMS" claim: a server only lists what its version and
 * configuration enforce, and a client relying on a capability unknown to an older server fails closed.</p>
 */
public final class HiveCatalogHandshake {
  private static final Logger LOG = LoggerFactory.getLogger(HiveCatalogHandshake.class);
  /** Request header carrying the client nonce on the config request. */
  public static final String NONCE_HEADER = "X-Hive-Catalog-Nonce";
  /** Catalog property through which the Iceberg REST client sends {@link #NONCE_HEADER}. */
  public static final String NONCE_PROPERTY = "header." + NONCE_HEADER;
  /** Config override holding the base64 X.509 encoding of the public key that verifies the signature. */
  public static final String PUBLIC_KEY_PROPERTY = "hive.catalog.public-key";
  /** Config override holding the comma-separated names of the capabilities the catalog enforces. */
  public static final String CAPABILITIES_PROPERTY = "hive.catalog.capabilities";
  /** Config override holding the base64 signature of the nonce and the capabilities. */
  public static final String SIGNATURE_PROPERTY = "hive.catalog.signature";

  private static final String ALGORITHM = "Ed25519";
  // Domain separation: the key signs handshake answers only
  private static final String CONTEXT = "hive-catalog-handshake-v1";
  private static final int NONCE_BYTES = 32;
  private static final SecureRandom RANDOM = new SecureRandom();

  /** A guarantee a catalog enforces on view properties it reports. */
  public enum Capability {
    /**
     * The catalog reports in {@link HiveCatalog#VIEW_AUTHORIZED_PROPERTY} the {@code Authorized} state HMS recorded
     * for the returned view version, whatever clients set or remove in the view properties.
     */
    VIEW_AUTHORIZATION("view-authorization"),
    /**
     * The catalog reports in {@link HiveCatalog#HMS_TABLE_OWNER} the owner HMS recorded for a view, or no owner if
     * HMS records none, whatever clients set or remove in the view properties.
     */
    OWNER("owner");

    private final String wireName;

    Capability(String wireName) {
      this.wireName = wireName;
    }

    /**
     * @return the name of the capability in {@link #CAPABILITIES_PROPERTY}
     */
    public String wireName() {
      return wireName;
    }
  }

  private HiveCatalogHandshake() {
  }

  /**
   * @return a fresh nonce for one connection, base64url encoded
   */
  public static String newNonce() {
    byte[] nonce = new byte[NONCE_BYTES];
    RANDOM.nextBytes(nonce);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(nonce);
  }

  /**
   * @param nonce a nonce received from a client, possibly null
   * @return whether it has the form of a nonce made by {@link #newNonce()}
   */
  public static boolean isValidNonce(String nonce) {
    if (nonce == null) {
      return false;
    }
    try {
      return Base64.getUrlDecoder().decode(nonce).length == NONCE_BYTES;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  /**
   * @param capabilities the capabilities the catalog enforces
   * @return a signer holding a key pair generated now, kept in memory only; if no key pair can be generated, a
   *     signer answering no nonce, so that clients fail closed rather than the catalog failing to start
   */
  public static Signer newSigner(Set<Capability> capabilities) {
    KeyPair keyPair = null;
    try {
      keyPair = KeyPairGenerator.getInstance(ALGORITHM).generateKeyPair();
    } catch (GeneralSecurityException e) {
      LOG.warn("Cannot generate the catalog handshake key pair, the catalog will prove no guarantee", e);
    }
    return new Signer(keyPair, capabilities);
  }

  /**
   * Verifies the answer of a catalog to the nonce a client sent.
   *
   * @param nonce the nonce sent by the client, as kept by the client (never read back from the properties)
   * @param properties the catalog properties after the config request, server overrides included
   * @return the capabilities the catalog proved it enforces; empty if it did not answer or the answer does not
   *     verify. Capability names this version does not know are ignored.
   */
  public static Set<Capability> verify(String nonce, Map<String, String> properties) {
    if (!isValidNonce(nonce) || properties == null) {
      return Collections.emptySet();
    }
    String publicKey = properties.get(PUBLIC_KEY_PROPERTY);
    String capabilities = properties.get(CAPABILITIES_PROPERTY);
    String signature = properties.get(SIGNATURE_PROPERTY);
    if (publicKey == null || capabilities == null || signature == null) {
      return Collections.emptySet();
    }
    try {
      PublicKey key = KeyFactory.getInstance(ALGORITHM)
          .generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(publicKey)));
      Signature verifier = Signature.getInstance(ALGORITHM);
      verifier.initVerify(key);
      verifier.update(signedMessage(nonce, capabilities));
      if (!verifier.verify(Base64.getDecoder().decode(signature))) {
        LOG.warn("The catalog handshake answer does not verify, the catalog proves no guarantee");
        return Collections.emptySet();
      }
    } catch (GeneralSecurityException | IllegalArgumentException e) {
      LOG.warn("The catalog handshake answer is malformed, the catalog proves no guarantee", e);
      return Collections.emptySet();
    }
    Set<String> names = Arrays.stream(capabilities.split(",")).map(String::trim).collect(Collectors.toSet());
    Set<Capability> proven = EnumSet.noneOf(Capability.class);
    for (Capability capability : Capability.values()) {
      if (names.contains(capability.wireName())) {
        proven.add(capability);
      }
    }
    return proven;
  }

  private static byte[] signedMessage(String nonce, String capabilities) {
    return (CONTEXT + '\n' + nonce + '\n' + capabilities).getBytes(StandardCharsets.UTF_8);
  }

  /** Server side of the handshake: signs client nonces with a key pair generated at startup. */
  public static final class Signer {
    // Null if no key pair could be generated: no nonce is answered
    private final KeyPair keyPair;
    private final String publicKey;
    private final String capabilities;

    @VisibleForTesting
    Signer(KeyPair keyPair, Set<Capability> capabilities) {
      this.keyPair = keyPair;
      this.publicKey = keyPair == null ? null : Base64.getEncoder().encodeToString(keyPair.getPublic().getEncoded());
      this.capabilities = capabilities.stream().map(Capability::wireName).sorted().collect(Collectors.joining(","));
    }

    /**
     * @param nonce the nonce received from a client, possibly null or malformed
     * @return the config overrides answering the nonce, empty if it is not a valid nonce or cannot be signed
     */
    public Map<String, String> answer(String nonce) {
      if (keyPair == null || !isValidNonce(nonce)) {
        return ImmutableMap.of();
      }
      try {
        Signature signer = Signature.getInstance(ALGORITHM);
        signer.initSign(keyPair.getPrivate());
        signer.update(signedMessage(nonce, capabilities));
        return ImmutableMap.of(
            PUBLIC_KEY_PROPERTY, publicKey,
            CAPABILITIES_PROPERTY, capabilities,
            SIGNATURE_PROPERTY, Base64.getEncoder().encodeToString(signer.sign()));
      } catch (GeneralSecurityException e) {
        // Fail closed for this client rather than failing the config request of every client
        LOG.warn("Cannot sign the catalog handshake nonce, the catalog proves no guarantee", e);
        return ImmutableMap.of();
      }
    }
  }
}
