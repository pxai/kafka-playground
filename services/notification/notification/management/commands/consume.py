import logging

from django.core.management.base import BaseCommand

from notification.models import Notification
from shared.events import BOOKINGS, PAYMENTS, consume

log = logging.getLogger("notification")

SUBJECTS = {
    "booking.requested": "We received your booking for {room_name}",
    "payment.succeeded": "Payment receipt: {amount} EUR",
    "payment.failed": "Payment declined: {reason}",
    "booking.confirmed": "Your stay at {room_name} is confirmed!",
    "booking.cancelled": "Your booking for {room_name} was cancelled",
}


def on_event(event):
    """bookings + payments -> 'send' an email (we just store and log it)."""
    template = SUBJECTS.get(event["type"])
    if template is None:
        return
    if Notification.objects.filter(event_id=event["id"]).exists():
        return  # idempotent: never email twice for the same event
    data = event["data"]
    n = Notification.objects.create(
        event_id=event["id"],
        booking_id=data["booking_id"],
        email=data["email"],
        event_type=event["type"],
        subject=template.format(**data),
    )
    log.info("EMAIL to=%s subject=%r", n.email, n.subject)


class Command(BaseCommand):
    help = "Consume booking and payment events and notify guests"

    def handle(self, *args, **options):
        consume([BOOKINGS, PAYMENTS], on_event)
