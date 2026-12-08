"""Stream type classes for tap-navan."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, ClassVar

from dateutil.relativedelta import relativedelta
from hotglue_singer_sdk import typing as th  # JSON Schema typing helpers
from typing_extensions import override

from tap_navan.client import NavanStream

# Navan rejects date filter ranges outside this lookback window.
_MAX_DATE_LOOKBACK = relativedelta(months=2)


class TransactionsStream(NavanStream):
    """Stream for Navan expense transactions.

    Always re-pulls READY_TO_EXPORT rows (no incremental bookmark) so updates
    that stay exportable are not skipped after a prior sync.
    """

    name = "transactions"
    path = "/expense/transactions?erp_sync_status=READY_TO_EXPORT"
    primary_keys: ClassVar[list[str]] = ["id"]
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, description="Transaction UUID"),
        th.Property("transaction_type", th.StringType),
        th.Property("transaction_description", th.StringType),
        th.Property("activity_type", th.StringType),
        th.Property("authorization_date", th.DateType),
        th.Property("posted_date", th.DateType),
        th.Property("posted_date_time", th.DateTimeType),
        th.Property("transaction_date", th.DateType),
        th.Property("erp_effective_date", th.DateType),
        th.Property("last_approver_action_date", th.DateType),
        th.Property(
            "modified_timestamp",
            th.DateTimeType,
            description="Last modification time",
        ),
        th.Property("posted_amount", th.StringType),
        th.Property("posted_currency", th.StringType),
        th.Property("original_amount", th.StringType),
        th.Property("original_currency", th.StringType),
        th.Property("personal_amount", th.StringType),
        th.Property("rejected_amount", th.StringType),
        th.Property("vendor_name", th.StringType),
        th.Property("vendor_category", th.StringType),
        th.Property("vendor_address", th.StringType),
        th.Property("personal", th.BooleanType),
        th.Property("gl_code_number", th.StringType),
        th.Property("gl_code_name", th.StringType),
        th.Property("statement_id", th.StringType),
        th.Property("exchange_rate", th.NumberType),
        th.Property("cardholder", th.StringType),
        th.Property("cardholder_email", th.StringType),
        th.Property("employee_id", th.StringType),
        th.Property("legal_entity", th.StringType),
        th.Property("department", th.StringType),
        th.Property("region", th.StringType),
        th.Property("subsidiary", th.StringType),
        th.Property("cost_center", th.StringType),
        th.Property("user_attributes", th.ObjectType()),
        th.Property("traveler_department", th.StringType),
        th.Property("traveler_region", th.StringType),
        th.Property("traveler_subsidiary", th.StringType),
        th.Property("traveler_cost_center", th.StringType),
        th.Property("traveler_user_attributes", th.ObjectType()),
        th.Property(
            "trip_uuid",
            th.StringType,
            description="Linked trip UUID (travel bookings only)",
        ),
        th.Property(
            "trip_name",
            th.StringType,
            description="Linked trip name (travel bookings only)",
        ),
        th.Property(
            "trip_purpose",
            th.StringType,
            description="Linked trip purpose / reason for travel",
        ),
        th.Property("invoice_date", th.DateType),
        th.Property("invoice_number", th.StringType),
        th.Property("participants", th.StringType),
        th.Property("erp_sync_status", th.StringType),
        th.Property("approval_status", th.StringType),
        th.Property("flag_status", th.StringType),
        th.Property("flagged", th.BooleanType),
        th.Property("flag_reasons", th.StringType),
        th.Property("approver_type", th.StringType),
        th.Property("approved_by_email", th.StringType),
        th.Property("receipt", th.StringType),
        th.Property("receipt_navan", th.StringType),
        th.Property("policy", th.StringType),
        th.Property("policy_category", th.StringType),
        th.Property("itemized", th.BooleanType),
        th.Property("booking_details", th.ObjectType()),
        th.Property("line_items", th.ArrayType(th.ObjectType())),
        th.Property("custom_field_values", th.ArrayType(th.ObjectType())),
        th.Property("manually_added_date", th.DateType),
        th.Property("reimbursement_method", th.StringType),
        th.Property("reimbursement_date", th.DateType),
        th.Property("reimbursement_amount", th.StringType),
        th.Property("reimbursement_currency", th.StringType),
        th.Property("reimbursement_exchange_rate", th.NumberType),
        th.Property("direct_reimbursement_fee_amount", th.StringType),
        th.Property("billable_entity_amount", th.StringType),
        th.Property("billable_entity_currency", th.StringType),
        th.Property("distance_amount", th.StringType),
        th.Property("distance_unit", th.StringType),
        th.Property("tax_details", th.ArrayType(th.ObjectType())),
        th.Property("_type", th.StringType),
        th.Property("e_receipt", th.StringType),
        th.Property("e_receipt_navan", th.StringType),
        # Card / Connect fields returned on NavanCardTransactionDetails (and related)
        th.Property("source_id", th.StringType),
        th.Property("card_description", th.StringType),
        th.Property("card_source", th.StringType),
        th.Property("activity_description", th.StringType),
        th.Property("fx_fee_amount", th.StringType),
        th.Property("accrued_rebate_amount", th.NumberType),
        th.Property("rebate_type", th.StringType),
        th.Property("affidavit", th.StringType),
        th.Property(
            "reporting_transaction_id",
            th.StringType,
            description="Connect card network transaction id (Visa/Mastercard)",
        ),
    ).to_dict()

    def _parse_timestamp(self, value: Any) -> datetime:
        """Parse an API / config timestamp into a timezone-aware UTC datetime."""
        ts = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        return ts

    def _has_prior_state(self, context: dict | None) -> bool:
        """Return True when this is not a fresh full sync (prior bookmarks exist).

        The SDK creates an empty bookmark dict at sync start, so only non-empty
        stream state counts. The result is cached for the run so writing the
        ``windowed_resync`` marker does not change the date window mid-sync.
        """
        del context  # Partitioned state is not used; bookmarks are stream-level.
        cached = getattr(self, "_has_prior_state_cached", None)
        if cached is not None:
            return cached

        stream_state = ((self.tap_state or {}).get("bookmarks") or {}).get(
            self.name
        ) or {}
        result = bool(stream_state)
        self._has_prior_state_cached = result
        return result

    def _date_modified_bounds(self, context: dict | None) -> tuple[date, date]:
        """Return a date_modified range within Navan's lookback limit.

        Full sync (no prior state): optional ``start_date``, else max lookback.
        Subsequent syncs: first day of the prior month through today (last two
        calendar periods), so READY_TO_EXPORT rows can be re-pulled after updates.
        """
        today = datetime.now(timezone.utc).date()
        earliest_allowed = today - _MAX_DATE_LOOKBACK

        if self._has_prior_state(context):
            start = today.replace(day=1) - relativedelta(months=1)
        else:
            start = earliest_allowed
            start_date_raw = self.config.get("start_date")
            if start_date_raw:
                start = self._parse_timestamp(start_date_raw).date()

        return max(start, earliest_allowed), today

    def _mark_windowed_resync(self, context: dict | None) -> None:
        """Persist a marker so the next job uses the rolling two-period window."""
        self.get_context_state(context)["windowed_resync"] = True

    @override
    def get_url_params(
        self,
        context: dict | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        """Add transaction filters required by the expense transactions endpoint."""
        params = super().get_url_params(context, next_page_token)
        date_from, date_to = self._date_modified_bounds(context)
        self._mark_windowed_resync(context)
        params.update(
            {
                # TRANSACTIONS = Navan cards; CONNECT = BYO cards; MANUAL = reimbursements
                "type": "TRANSACTIONS,MANUAL_TRANSACTIONS,CONNECT",
                "date_modified.from": date_from.isoformat(),
                "date_modified.to": date_to.isoformat(),
                # BOOKING adds travel/booking fields (trip_*); ERP alone omits them.
                "include_field_group": "ERP,BOOKING",
            }
        )
        return params

    @override
    def post_process(self, row: dict, context: dict | None = None) -> dict | None:
        """Promote trip_* from booking_details onto the record root."""
        booking = row.get("booking_details") or {}
        for key in ("trip_uuid", "trip_name", "trip_purpose"):
            row.setdefault(key, booking.get(key))
        return row


class StatementPaymentsStream(TransactionsStream):
    """Stream for Navan expense statement payments (excludes refunds)."""

    name = "statement_payments"
    path = "/expense/statement-payments"

    @override
    def get_url_params(
        self,
        context: dict | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        """Date-modified bounds only — no transactions filter."""
        params = super(TransactionsStream, self).get_url_params(context, next_page_token)
        date_from, date_to = self._date_modified_bounds(context)
        self._mark_windowed_resync(context)
        params.update(
            {
                "date_modified.from": date_from.isoformat(),
                "date_modified.to": date_to.isoformat(),
                "include_field_group": "ERP",
            }
        )
        return params

    @override
    def post_process(self, row: dict, context: dict | None = None) -> dict | None:
        """Drop statement payment refunds.

        These aren't currently supported by the integration.
        """
        if row.get("activity_type") == "Statement Payment Refund":
            return None
        return super().post_process(row, context)
