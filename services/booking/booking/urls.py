from django.urls import path

from shared.views import health

from . import views

urlpatterns = [
    path("health/", health),
    path("api/bookings/", views.bookings),
    path("api/bookings/<int:pk>/", views.booking_detail),
]
