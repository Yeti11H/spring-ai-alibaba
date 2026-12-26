/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alibaba.cloud.ai.graph.serializer.plain_text.jackson;

import java.lang.reflect.Array;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;

/**
 * Refuses a map that carries a key the serializer reserves for its own type markers.
 * <p>
 * The plain text Jackson serializer marks the type of a node with the keys
 * {@code @type}, {@code @class} and {@code @typeHint}. The state of a graph is a plain
 * map, so a map that carries such a key collides with those markers. On the way back
 * the key is either dropped without a word, or it is read as a type and the read
 * fails. Neither outcome is acceptable for data the user put in the state, so the
 * serializer refuses it and names the key that has to be renamed.
 * </p>
 * <p>
 * The check runs on the data as the user handed it over, before the serializer turns
 * it into JSON. The markers the framework writes itself are produced by that
 * conversion, so they are never seen by the check and are not affected by it.
 * </p>
 */
final class ReservedMarkerKeyChecker {

	/** The keys the serializer reserves for its own type markers. */
	static final String[] RESERVED_KEYS = { "@type", "@class", "@typeHint" };

	private ReservedMarkerKeyChecker() {
	}

	/**
	 * Checks a value and everything below it.
	 * @param value the value to check
	 * @param path where the value sits, in the form {@code state.payload}
	 * @throws ReservedMarkerKeyException if a reserved key is found
	 */
	static void check(Object value, String path) throws ReservedMarkerKeyException {
		if (value == null) {
			return;
		}

		if (value instanceof Map<?, ?> map) {
			for (Object key : map.keySet()) {
				if (key instanceof String name && isReserved(name)) {
					throw new ReservedMarkerKeyException(name, path + "." + name);
				}
			}
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				Object key = entry.getKey();
				String childPath = (key instanceof String name) ? path + "." + name : path + ".<key>";
				check(entry.getValue(), childPath);
			}
			return;
		}

		if (value instanceof Collection<?> collection) {
			int index = 0;
			for (Object element : collection) {
				check(element, path + "[" + index + "]");
				index++;
			}
			return;
		}

		if (value.getClass().isArray()) {
			int length = Array.getLength(value);
			for (int index = 0; index < length; index++) {
				check(Array.get(value, index), path + "[" + index + "]");
			}
			return;
		}

		if (value instanceof Optional<?> optional && optional.isPresent()) {
			check(optional.get(), path);
		}
	}

	/**
	 * Whether the key is one of the reserved type markers.
	 * @param key the key
	 * @return {@code true} if the serializer reserves it
	 */
	static boolean isReserved(String key) {
		for (String reserved : RESERVED_KEYS) {
			if (reserved.equals(key)) {
				return true;
			}
		}
		return false;
	}

}
