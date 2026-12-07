from django.db.models import F
from django.core.management.base import BaseCommand

from catalog.models import Room
from shared.events import BOOKINGS, consume


def on_event(event):
    """bookings (booking.confirmed) -> one room fewer available."""
    if event["type"] == "booking.confirmed":
        Room.objects.filter(pk=event["data"]["room_id"], available__gt=0).update(available=F("available") - 1)


class Command(BaseCommand):
    help = "Consume booking events and keep room availability in sync"

    def handle(self, *args, **options):
        consume([BOOKINGS], on_event)
