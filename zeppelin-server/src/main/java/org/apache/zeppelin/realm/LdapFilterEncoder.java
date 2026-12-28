/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.zeppelin.realm;

/**
 * Escapes user-supplied values for safe inclusion in LDAP search filter
 * strings as defined by RFC 4515 section 3.
 *
 * <p>This is distinct from RFC 4514 (Distinguished Name) escaping. The two
 * RFCs cover overlapping but different metacharacter sets; mixing them up
 * is a known source of LDAP filter injection vulnerabilities.
 *
 * <p>The characters that <strong>must</strong> be escaped in a filter
 * <em>AssertionValue</em> are:
 * <ul>
 *   <li>{@code U+0000} (NUL) — encoded as {@code \00}</li>
 *   <li>{@code (} — encoded as {@code \28}</li>
 *   <li>{@code )} — encoded as {@code \29}</li>
 *   <li>{@code *} — encoded as {@code \2a}</li>
 *   <li>{@code \\} — encoded as {@code \5c}</li>
 * </ul>
 */
public final class LdapFilterEncoder {

  private LdapFilterEncoder() {
  }

  /**
   * Escapes the given value for safe inclusion in an LDAP filter
   * AssertionValue per RFC 4515.
   *
   * @param input raw value, may be {@code null}
   * @return RFC 4515-escaped value, or {@code null} if input was {@code null}
   */
  public static String escapeFilterValue(String input) {
    if (input == null) {
      return null;
    }
    StringBuilder sb = new StringBuilder(input.length());
    for (int i = 0; i < input.length(); i++) {
      char c = input.charAt(i);
      switch (c) {
        case '\\':
          sb.append("\\5c");
          break;
        case '(':
          sb.append("\\28");
          break;
        case ')':
          sb.append("\\29");
          break;
        case '*':
          sb.append("\\2a");
          break;
        case '\0':
          sb.append("\\00");
          break;
        default:
          sb.append(c);
          break;
      }
    }
    return sb.toString();
  }
}
