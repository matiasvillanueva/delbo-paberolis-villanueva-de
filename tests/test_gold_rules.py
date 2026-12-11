from commons.flights import slot_hour
from gold.build_star import precipitation_category, wind_category
from gold.build_training import dataset_split, prior_delay_rates
from silver.build_silver import scheduled_hour, scheduled_minute


def test_slot_hour_floors_to_six_hours():
    assert [slot_hour(hour) for hour in (0, 5, 6, 11, 12, 17, 18, 23)] == [
        0, 0, 6, 6, 12, 12, 18, 18,
    ]


def test_scheduled_hour_treats_2400_as_midnight():
    assert scheduled_hour("600") == 6
    assert scheduled_minute("600") == 0
    assert (scheduled_hour("2400"), scheduled_minute("2400")) == (0, 0)
    assert scheduled_hour("2359") == 23


def test_weather_bands_use_the_published_cuts():
    assert precipitation_category(0) == "sin_precipitacion"
    assert precipitation_category(2.49) == "leve"
    assert precipitation_category(2.5) == "moderada"
    assert precipitation_category(7.6) == "intensa"
    assert precipitation_category(None) is None
    assert wind_category(11.9) == "calmo"
    assert wind_category(12) == "brisa"
    assert wind_category(29) == "fuerte"


def test_split_is_temporal():
    assert dataset_split("2015-08-31", "2015-08-31", "2015-10-31") == "train"
    assert dataset_split("2015-09-01", "2015-08-31", "2015-10-31") == "validation"
    assert dataset_split("2015-11-01", "2015-08-31", "2015-10-31") == "test"


def test_prior_delay_rate_does_not_see_the_same_day():
    # Día 1: 4 demorados de 10. Día 2: 1 de 10. El día 2 solo puede ver el día 1.
    assert prior_delay_rates([(10, 4), (10, 1)]) == [None, 0.4]
