"""Explicit Spark schema for the raw TMDB payload.

Why not let Spark infer it? Inference reads the data twice and, worse, guesses
differently depending on what happens to be in today's file. A movie with a
null 'budget' in every row would be inferred as string. An explicit schema
makes the pipeline deterministic: the same input shape every single run.
"""
from pyspark.sql.types import (
    ArrayType, DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

_named = StructType([
    StructField("id", LongType(), True),
    StructField("name", StringType(), True),
])

_language = StructType([
    StructField("iso_639_1", StringType(), True),
    StructField("english_name", StringType(), True),
    StructField("name", StringType(), True),
])

_country = StructType([
    StructField("iso_3166_1", StringType(), True),
    StructField("name", StringType(), True),
])

_cast_member = StructType([
    StructField("name", StringType(), True),
    StructField("character", StringType(), True),
    StructField("order", IntegerType(), True),
])

_crew_member = StructType([
    StructField("name", StringType(), True),
    StructField("job", StringType(), True),
    StructField("department", StringType(), True),
])

_credits = StructType([
    StructField("cast", ArrayType(_cast_member), True),
    StructField("crew", ArrayType(_crew_member), True),
])

MOVIE_SCHEMA = StructType([
    StructField("id", LongType(), True),
    StructField("title", StringType(), True),
    StructField("tagline", StringType(), True),
    StructField("overview", StringType(), True),
    StructField("status", StringType(), True),
    StructField("release_date", StringType(), True),   # parsed to date later
    StructField("budget", DoubleType(), True),
    StructField("revenue", DoubleType(), True),
    StructField("runtime", DoubleType(), True),
    StructField("popularity", DoubleType(), True),
    StructField("vote_count", LongType(), True),
    StructField("vote_average", DoubleType(), True),
    StructField("original_language", StringType(), True),
    StructField("original_title", StringType(), True),
    StructField("poster_path", StringType(), True),
    StructField("adult", StringType(), True),
    StructField("video", StringType(), True),
    StructField("homepage", StringType(), True),
    StructField("imdb_id", StringType(), True),
    StructField("belongs_to_collection", _named, True),
    StructField("genres", ArrayType(_named), True),
    StructField("production_companies", ArrayType(_named), True),
    StructField("production_countries", ArrayType(_country), True),
    StructField("spoken_languages", ArrayType(_language), True),
    StructField("credits", _credits, True),
])
