from django.http import JsonResponse

from .models import Payment


def payments(request):
    return JsonResponse(list(Payment.objects.order_by("-id").values()), safe=False)
