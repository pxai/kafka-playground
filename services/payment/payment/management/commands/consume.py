import os
import time
from decimal import Decimal

from django.core.management.base import BaseCommand

from payment.models import Payment
from shared.events import BOOKINGS, PAYMENTS, consume, publish

# Fake payment gateway rules: anything above the limit is declined.
LIMIT = Decimal(os.environ.get("PAYMENT_LIMIT", "1000"))
DELAY = float(os.environ.get("PAYMENT_DELAY_SECONDS", "2"))  # so you can watch PENDING in the UI


def on_event(event):
    """bookings (booking.requested) -> charge -> payments (succeeded/failed)."""
    if event["type"] != "booking.requested":
        return
    data = event["data"]
    if Payment.objects.filter(request_event_id=event["id"]).exists():
        return  # idempotent: this exact request was already charged (redelivery/replay)
    time.sleep(DELAY)
    amount = Decimal(data["amount"])
    ok = amount <= LIMIT
    payment = Payment.objects.create(
        request_event_id=event["id"],
        booking_id=data["booking_id"],
        email=data["email"],
        amount=amount,
        status="SUCCEEDED" if ok else "FAILED",
        reason="" if ok else f"amount {amount} exceeds limit {LIMIT}",
    )
    publish(
        PAYMENTS,
        "payment.succeeded" if ok else "payment.failed",
        {
            "payment_id": payment.id,
            "booking_id": payment.booking_id,
            "email": payment.email,
            "amount": str(payment.amount),
            "reason": payment.reason,
        },
        key=payment.booking_id,
    )


class Command(BaseCommand):
    help = "Consume booking requests and process payments"

    def handle(self, *args, **options):
        consume([BOOKINGS], on_event)
