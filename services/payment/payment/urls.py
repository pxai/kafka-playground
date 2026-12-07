from django.urls import path

from shared.views import health

from . import views

urlpatterns = [
    path("health/", health),
    path("api/payments/", views.payments),
]
