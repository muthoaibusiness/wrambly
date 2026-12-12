package models

import "github.com/google/uuid"

// JobEventInboundDeferral is emitted by the worker when a synced inbound message is a delay notice for one of
// our sends: the receiving server could not deliver yet and is still retrying. It is not a failure. The consumer
// records it as evidence on the send and never acts on the address.
type JobEventInboundDeferral struct {
	UserID  uuid.UUID `json:"user_id" avro:"user_id"`
	EmailID uuid.UUID `json:"email_id" avro:"email_id"`
	// OriginalMessageID is the RFC Message-ID of the delayed outbound message.
	OriginalMessageID string `json:"original_message_id" avro:"original_message_id"`
	// FailedRecipient is the address the notice names, when it exposed one.
	FailedRecipient string `json:"failed_recipient" avro:"failed_recipient"`
	// Reason is the notice's status and diagnostic, or its subject when it has neither.
	Reason string `json:"reason" avro:"reason"`
	// NoticeID tells one delay notice from the next about the same send: the notice's own Message-ID, else its
	// status and date.
	NoticeID string `json:"notice_id" avro:"notice_id"`
}
