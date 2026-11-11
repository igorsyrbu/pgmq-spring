/*
 * Copyright 2026 the pgmq-spring authors.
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
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package io.github.pgmqspring.core;

import java.time.OffsetDateTime;

/**
 * A row of {@code pgmq.list_topic_bindings()}: a queue that receives the messages sent to routing
 * keys matching a pattern.
 *
 * @param pattern the topic pattern, dot-separated, where {@code *} matches exactly one segment and
 *     {@code #} matches zero or more
 * @param queue the bound queue
 * @param boundAt when the binding was created
 */
public record TopicBinding(String pattern, String queue, OffsetDateTime boundAt) {
}
