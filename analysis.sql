'''1. Топ-5 часов дня по среднему чеку поездки'''
select hour_of_day, avg(total_amount) as avg_amount
from trips
group by hour_of_day
order by avg_amount desc
limit 5

'''2. Количество поездок по дням недели — отсортируй по убыванию'''
select count(*) as counts_trips, day_of_week
from trips
group by day_of_week
order by counts_trips desc;

'''3. Средняя длительность поездки для каждого passenger_count (только 1–6 пассажиров)'''
SELECT passenger_count, AVG(trip_duration_min) AS avg_duration
FROM trips
WHERE passenger_count BETWEEN 1 AND 6
GROUP BY passenger_count
ORDER BY passenger_count;

'''4. Найди поездки, где чаевые (tip_amount) составили больше 30% от стоимости (fare_amount) — сколько их в процентах от общего числа?'''
select (COUNT(*) filter (
    where fare_amount > 0
    and tip_amount/fare_amount > 0.3
)) / (COUNT(*)::DECIMAL) * 100 as true_trips
from trips;

'''5. Подзапрос: выведи все поездки, где fare_amount выше среднего по своему часу дня'''
SELECT *
FROM trips t1
WHERE fare_amount > (
    SELECT AVG(fare_amount)
    FROM trips t2
    WHERE t2.hour_of_day = t1.hour_of_day
)
limit 100;