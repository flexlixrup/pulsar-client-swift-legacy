//
//  MessageMetadata.swift
//  pulsar-client-swift
//
//  Created by Felix Ruppert on 29.06.25.
//

public struct MessageMetadata: Sendable {
	let messageId: Int
	let publishTimestamp: Int
}
