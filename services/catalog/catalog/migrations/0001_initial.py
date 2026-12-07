from django.db import migrations, models

SEED = [
    ("Aurora Grand", "Bilbao", "Standard Double", "89.00", 5),
    ("Aurora Grand", "Bilbao", "Ria View Suite", "240.00", 2),
    ("Aurora Beach", "San Sebastian", "Ocean Room", "150.00", 4),
    ("Aurora Beach", "San Sebastian", "Penthouse", "520.00", 1),
]


def seed(apps, schema_editor):
    Room = apps.get_model("catalog", "Room")
    for hotel, city, name, price, available in SEED:
        Room.objects.create(hotel=hotel, city=city, name=name, price_per_night=price, available=available)


class Migration(migrations.Migration):
    initial = True
    dependencies = []

    operations = [
        migrations.CreateModel(
            name="Room",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("hotel", models.CharField(max_length=200)),
                ("city", models.CharField(max_length=100)),
                ("name", models.CharField(max_length=200)),
                ("price_per_night", models.DecimalField(decimal_places=2, max_digits=8)),
                ("available", models.PositiveIntegerField(default=0)),
            ],
        ),
        migrations.RunPython(seed, migrations.RunPython.noop),
    ]
