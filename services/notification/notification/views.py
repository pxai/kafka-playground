from django.http import JsonResponse

from .models import Notification


def notifications(request):
    qs = Notification.objects.order_by("-id")
    if "booking_id" in request.GET:
        qs = qs.filter(booking_id=request.GET["booking_id"])
    return JsonResponse(list(qs.values()), safe=False)
