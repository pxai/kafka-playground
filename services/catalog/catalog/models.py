from django.db import models


class Room(models.Model):
    hotel = models.CharField(max_length=200)
    city = models.CharField(max_length=100)
    name = models.CharField(max_length=200)
    price_per_night = models.DecimalField(max_digits=8, decimal_places=2)
    available = models.PositiveIntegerField(default=0)
