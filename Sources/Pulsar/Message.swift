// Copyright 2025 Felix Ruppert
//
// Licensed under the Apache License, Version 2.0 (the License );
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an AS IS BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// A Pulsar Message.
public struct Message<T: PulsarPayload>: Sendable {
	/// The payload i.e. the actual message of a Pulsar Message.
	public let payload: T

	/// The metadata of the Message.
	public let metadata: MessageMetadata?
	let pulsarMessage: PulsarMessage?

	/// Create a new Pulsar Message.
	/// - Parameters:
	///		- payload: The payload of the Pulsar Message.
	/// 	- metadata: The metadata of the message. Do not fill manually on producing!
	public init(payload: T, metadata: MessageMetadata? = nil) {
		self.metadata = metadata
		self.pulsarMessage = nil
		self.payload = payload
	}

	init(payload: T, metadata: MessageMetadata? = nil, pulsarMessage: PulsarMessage) {
		self.metadata = metadata
		self.pulsarMessage = pulsarMessage
		self.payload = payload
	}
}
