from django.db import migrations, models


class Migration(migrations.Migration):
    initial = True
    dependencies = []

    operations = [
        migrations.CreateModel(
            name="Booking",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("room_id", models.IntegerField()),
                ("room_name", models.CharField(max_length=200)),
                ("guest_name", models.CharField(max_length=200)),
                ("email", models.EmailField(max_length=254)),
                ("nights", models.PositiveIntegerField()),
                ("amount", models.DecimalField(decimal_places=2, max_digits=10)),
                ("status", models.CharField(choices=[("PENDING", "PENDING"), ("CONFIRMED", "CONFIRMED"), ("CANCELLED", "CANCELLED")], default="PENDING", max_length=20)),
                ("reason", models.CharField(blank=True, max_length=200)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
            ],
        ),
    ]
