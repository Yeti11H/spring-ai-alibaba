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
package com.alibaba.cloud.ai.graph.agent.a2a;

/**
 * Thrown when a call to a remote A2A agent fails.
 * <p>
 * The failure is reported instead of being turned into an empty or a partial result,
 * so that the caller can tell a successful call from a failed one. When the remote
 * agent already sent some content before the failure, that content is kept in
 * {@link #partialResult()}, so that the caller can decide what to do with it.
 * </p>
 */
public class A2aRemoteCallException extends RuntimeException {

	private final String partialResult;

	public A2aRemoteCallException(String message) {
		this(message, null, null);
	}

	public A2aRemoteCallException(String message, Throwable cause) {
		this(message, cause, null);
	}

	public A2aRemoteCallException(String message, Throwable cause, String partialResult) {
		super(message, cause);
		this.partialResult = partialResult;
	}

	/**
	 * Returns the content the remote agent sent before the failure.
	 * @return the partial result, or {@code null} when the failure happened before any
	 * content was received
	 */
	public String partialResult() {
		return this.partialResult;
	}

	/**
	 * Returns whether the remote agent sent some content before the failure.
	 * @return true when a partial result is available
	 */
	public boolean hasPartialResult() {
		return this.partialResult != null && !this.partialResult.isEmpty();
	}

}
