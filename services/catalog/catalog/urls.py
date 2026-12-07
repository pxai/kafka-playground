from django.urls import path

from shared.views import health

from . import views

urlpatterns = [
    path("", views.index, name="index"),
    path("rooms/<int:pk>/book/", views.book, name="book"),
    path("bookings/", views.bookings, name="bookings"),
    path("api/rooms/", views.rooms_api),
    path("health/", health),
]
