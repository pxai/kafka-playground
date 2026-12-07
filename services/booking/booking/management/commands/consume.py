from django.core.management.base import BaseCommand

from booking.models import Booking
from shared.events import BOOKINGS, PAYMENTS, consume, publish


def on_event(event):
    """payments -> update booking status -> bookings (confirmed/cancelled)."""
    data = event["data"]
    if event["type"] == "payment.succeeded":
        status, out = Booking.CONFIRMED, "booking.confirmed"
    elif event["type"] == "payment.failed":
        status, out = Booking.CANCELLED, "booking.cancelled"
    else:
        return
    booking = Booking.objects.filter(pk=data["booking_id"], status=Booking.PENDING).first()
    if booking is None:
        return  # unknown or already processed (idempotent)
    booking.status, booking.reason = status, data.get("reason", "")
    booking.save()
    publish(BOOKINGS, out, booking.as_event(), key=booking.id)


class Command(BaseCommand):
    help = "Consume payment events and confirm/cancel bookings"

    def handle(self, *args, **options):
        consume([PAYMENTS], on_event)
