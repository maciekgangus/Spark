from pyspark.sql import SparkSession
from pyspark.sql.functions import col, struct, collect_list, create_map

print("Łączenie z serwerem Spark Connect...")
spark = SparkSession.builder \
    .appName("DwaZadaniaSpark") \
    .remote("sc://localhost:15002") \
    .getOrCreate()
print(f"Połączono! Wersja Sparka: {spark.version}")


try:
    df = spark.read.csv("/home/maciekgangus/UCZELNIA/APACHE_SPARK/students.csv", header=True, inferSchema=True)
    print("\nDane wczytane pomyślnie.")
    df.show(5, truncate=False)
except Exception as e:
    print(f"BŁĄD: Nie można wczytać pliku CSV. Sprawdź ścieżkę. Błąd Sparka: {e}")
    spark.stop()
    exit()


print("\n--- START ZADANIE 1: Grupowanie wg Stopnia Studiów ---")
df_ze_struktura = df.withColumn(
    "dane_osoby",
    struct(col("Nazwisko"), col("Imie"), col("semestr"))
)

df_zgrupowany = df_ze_struktura.groupBy("stopien_studiow").agg(
    collect_list("dane_osoby").alias("lista_osob")
)

df_z_mapa = df_zgrupowany.withColumn(
    "mapa_stopnia",
    create_map(col("stopien_studiow"), col("lista_osob"))
)
final_df_zad1 = df_z_mapa.select("mapa_stopnia")

final_df_zad1.show(truncate=False)

print("--- KONIEC ZADANIE 1 ---")


print("\n\n--- START ZADANIE 2: Statystyka Imion ---")
statystyka_df = df.groupBy("Imie").count().orderBy("Imie")

statystyka_df.show()

print("--- KONIEC ZADANIE 2 ---")


spark.stop()
