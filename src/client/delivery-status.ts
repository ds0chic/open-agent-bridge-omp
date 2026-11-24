/**
 * Machine-readable classification of `failed` channel acks.
 *
 * A manual resend is only safe when the turn provably never reached the native
 * session. `turn/start` can be accepted and still fail upstream, so a generic
 * `failed` is not proof. The prefix is part of the stored ack detail and is
 * shared by the adapter, the Codex bridge and the registry's retry guard.
 */
export const PRE_NATIVE_FAILURE = "delivery_failed_pre_native:";
export const POST_ACCEPT_FAILURE = "delivery_failed_after_accept:";
/** Submitted to the native session but the response was lost: the outcome is
 *  UNKNOWN, not a proven failure and never auto-resendable. */
export const DELIVERY_UNKNOWN = "delivery_unknown:";

export function isResendableFailure(detail: string | undefined): boolean {
  return typeof detail === "string" && detail.startsWith(PRE_NATIVE_FAILURE);
}

export function isUnknownFailure(detail: string | undefined): boolean {
  return typeof detail === "string" && detail.startsWith(DELIVERY_UNKNOWN);
}
