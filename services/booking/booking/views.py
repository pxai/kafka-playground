import json
from decimal import Decimal

from django.http import JsonResponse
from django.shortcuts import get_object_or_404
from django.views.decorators.csrf import csrf_exempt

from shared.events import BOOKINGS, publish

from .models import Booking


@csrf_exempt
def bookings(request):
    if request.method == "POST":
        body = json.loads(request.body)
        nights = int(body["nights"])
        booking = Booking.objects.create(
            room_id=body["room_id"],
            room_name=body["room_name"],
            guest_name=body["guest_name"],
            email=body["email"],
            nights=nights,
            amount=Decimal(str(body["price_per_night"])) * nights,
        )
        publish(BOOKINGS, "booking.requested", booking.as_event(), key=booking.id)
        return JsonResponse(booking.as_event(), status=201)
    return JsonResponse([b.as_event() for b in Booking.objects.order_by("-id")], safe=False)


def booking_detail(request, pk):
    return JsonResponse(get_object_or_404(Booking, pk=pk).as_event())
