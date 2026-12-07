from django.conf import settings
from django.http import JsonResponse


def health(request):
    return JsonResponse({"service": settings.SERVICE_NAME, "status": "ok"})
