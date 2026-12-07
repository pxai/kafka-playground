import json
import os
import urllib.request

from django.http import JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.views.decorators.http import require_POST

from .models import Room

BOOKING_URL = os.environ.get("BOOKING_URL", "http://localhost:8001")
NOTIFICATION_URL = os.environ.get("NOTIFICATION_URL", "http://localhost:8003")


def _http(method, url, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read())


def index(request):
    return render(request, "catalog/index.html", {"rooms": Room.objects.order_by("hotel", "price_per_night")})


@require_POST
def book(request, pk):
    room = get_object_or_404(Room, pk=pk)
    _http(
        "POST",
        f"{BOOKING_URL}/api/bookings/",
        {
            "room_id": room.id,
            "room_name": f"{room.hotel} - {room.name}",
            "guest_name": request.POST["guest_name"],
            "email": request.POST["email"],
            "nights": int(request.POST["nights"]),
            "price_per_night": str(room.price_per_night),
        },
    )
    return redirect("bookings")


def bookings(request):
    errors = []
    try:
        items = _http("GET", f"{BOOKING_URL}/api/bookings/")
    except Exception as exc:
        items, errors = [], errors + [f"booking service: {exc}"]
    try:
        notes = _http("GET", f"{NOTIFICATION_URL}/api/notifications/")
    except Exception as exc:
        notes, errors = [], errors + [f"notification service: {exc}"]
    return render(request, "catalog/bookings.html", {"bookings": items, "notifications": notes, "errors": errors})


def rooms_api(request):
    return JsonResponse(list(Room.objects.values()), safe=False)
