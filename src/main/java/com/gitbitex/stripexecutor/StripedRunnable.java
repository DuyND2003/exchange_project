/*
 * Copyright (C) 2000-2012 Heinz Max Kabutz
 *
 * See the NOTICE file distributed with this work for additional
 * information regarding copyright ownership.  Heinz Max Kabutz licenses
 * this file to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License. You may
 * obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.gitbitex.stripexecutor;

/**
 * All of the Runnables in the same "Stripe" will be executed consecutively.
 *
 * @author Dr Heinz M. Kabutz
 * @see StripedExecutorService
 */
/**
 * Là một Runnable có stripe.
 *
 * - Kế thừa từ Runnable và StripedObject.
 * - Dùng khi muốn nộp task vào StripedExecutorService,
 *   trong đó task vừa có logic run(), vừa chỉ rõ stripe key.
 *
 * Ví dụ: một task updateBalance cho userId=123
 * → getStripe() = "123"
 * → hệ thống sẽ xếp nó cùng hàng với các task khác của userId=123.
 */
public interface StripedRunnable extends Runnable, StripedObject {
}