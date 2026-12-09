from pyspark import pipelines as dp

@dp.table(
    name = "bookings_bronze"
)

def bookings_bronze():
    df = spark.readStream.format("Cloudfiles")\
        .option("cloudFiles.format", "csv")\
        .load("/Volumes/databricksflight/raw/rawvolume/rawdata/bookings/")

    return df


@dp.table(
    name = "customers_bronze"
)

def customers_bronze():
    df = spark.readStream.format("Cloudfiles")\
        .option("cloudFiles.format", "csv")\
        .load("/Volumes/databricksflight/raw/rawvolume/rawdata/customers/")

    return df


@dp.table(
    name = "airports_bronze"
)

def airports_bronze():
    df = spark.readStream.format("Cloudfiles")\
        .option("cloudFiles.format", "csv")\
        .load("/Volumes/databricksflight/raw/rawvolume/rawdata/airports/")

    return df


@dp.table(
    name = "flights_bronze"
)

def flights_bronze():
    df = spark.readStream.format("Cloudfiles")\
        .option("cloudFiles.format", "csv")\
        .load("/Volumes/databricksflight/raw/rawvolume/rawdata/flights/")

    return df

    

    

    


        