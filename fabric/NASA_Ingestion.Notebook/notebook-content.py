# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "114e48ff-d704-4be7-8f4f-f585442c10e9",
# META       "default_lakehouse_name": "CosmicImpact_Lakehouse",
# META       "default_lakehouse_workspace_id": "73048386-d319-438d-b0c5-48008c306540",
# META       "known_lakehouses": [
# META         {
# META           "id": "114e48ff-d704-4be7-8f4f-f585442c10e9"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Bronze

# CELL ********************

import requests
import json
import pandas as pd

#Present the table on one line
pd.set_option("display.expand_frame_repr", False)

#pulling the json from the link
response_API = requests.get("https://ssd-api.jpl.nasa.gov/fireball.api")
response_API.raise_for_status()

#Storing the Json into a variable
fireball = response_API.json()

#Storing bronze data into a json
with open("/lakehouse/default/Files/fireball_raw.json", "w") as f:
    json.dump(fireball, f)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": false,
# META   "editable": true
# META }

# MARKDOWN ********************

# # Silver

# CELL ********************

df_silver = pd.DataFrame(columns=fireball['fields'], data=fireball['data'])

#Converting csv into the correct data types
df_silver = df_silver.astype({'date': 'datetime64[ns]', 'energy': 'float', 'impact-e': 'float', 'lat': 'float','lon': 'float', 'alt': 'float', 'vel': 'float'})

#Creates variable for duplicated rows
duplicate_rows = df_silver.duplicated()

#Prints total of duplicated rows
print("Duplicates found:", duplicate_rows.sum())

#Counts total amount of rows in dataframe
row_count = len(df_silver)

#Drops any duplicate rows from the table
df_silver = df_silver.drop_duplicates(ignore_index=True)

#Variable for the total rows after droping dupes
row_count_post = len(df_silver)

#Prints results of how many rows have been removed
print("Rows removed:", row_count - row_count_post)

#If statement for passing and failing 
if row_count_post == row_count - duplicate_rows.sum():
    print("Duplicate removal check: PASS")
else:
    print("Duplicate removal check: FAIL")

duplicate_dates = df_silver.duplicated(subset='date')

print("Duplicate dates", duplicate_dates.sum())

#Checking if there is only "N,W,S,E" in the columns lat-dir and lon-dir inverted using ~
invalid_lat_dir = ~df_silver["lat-dir"].isin(["N","S"]) & ~df_silver["lat-dir"].isna()
invalid_lon_dir = ~df_silver["lon-dir"].isin(["W","E"]) & ~df_silver["lon-dir"].isna()

#Prints the results
print("Invalid latitude-dir entries:",invalid_lat_dir.sum())
print("Invalid longitude-dir entries:",invalid_lon_dir.sum())

#Checks that the latitude and longitude are both in range
invalid_lat = (df_silver["lat"] > 90) | (df_silver["lat"] < 0)
invalid_lon = (df_silver["lon"] > 180) | (df_silver["lon"] < 0)

#prints any that are out of range
print("Invalid latitude entries:",invalid_lat.sum())
print("Invalid longitude entries:",invalid_lon.sum())

#New Column that's a copy of lat 
df_silver["lat_signed"] = df_silver["lat"]
#Using loc to find the rows and storing it in the new column lat-signed as a negative
df_silver.loc[df_silver["lat-dir"] == "S", "lat_signed"] = -df_silver["lat"]

#New Column that's a copy of lon 
df_silver["lon_signed"] = df_silver["lon"]
#Using loc to find the rows and storing it in the new column lon-signed as a negative
df_silver.loc[df_silver["lon-dir"] == "W", "lon_signed"] = -df_silver["lon"]

#Variables to check if South and West are negative and North and East are positive
negative_south_check = (df_silver["lat-dir"] == "S") & (df_silver["lat_signed"] > 0)
positive_north_check = (df_silver["lat-dir"] == "N") & (df_silver["lat_signed"] < 0)
negative_west_check = (df_silver["lon-dir"] == "W") & (df_silver["lon_signed"] > 0)
positive_east_check = (df_silver["lon-dir"] == "E") & (df_silver["lon_signed"] < 0)

#Checking totals expected result is 0 indicates that all S,N,W,E are written as intended
print ("South shown as positive results: ", negative_south_check.sum())
print ("North shown as negative results: ", positive_north_check.sum())
print ("West shown as positive results: ", negative_west_check.sum())
print ("East shown as negative results: ", positive_east_check.sum())

#Checking if energy has any values 0 or below
zero_energy = df_silver["energy"] <= 0

#Printing total that's less than or equal to 0
print ("Entries with 0 energy or below: ", zero_energy.sum())

#Checking if impact-e has any values 0 or below
zero_impact = df_silver['impact-e'] <= 0

#Printing total that's less than or equal to 0
print ("Entries with 0 impact energy or below:",zero_impact.sum())

#Renaming columns with - as it my cause errors in the future
df_silver = df_silver.rename(columns={"impact-e": "impact_e", "lat-dir": "lat_dir", "lon-dir": "lon_dir"})

#creating a spark dataframe 
spark_df = spark.createDataFrame(df_silver)

#writes to lakehouse and creates a new table called silver_fireballs
spark_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_fireballs")

#Reads the table
silver_check = spark.read.table("silver_fireballs")

df_count = len(df_silver)

#Check to see if it's written correctly by comparing total rows in dataframe and spark table
if (silver_check.count() == df_count):
    print("Rows in both tables match: Pass")
else:
    print("Count in both tables don't match: fail")

display(df_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Gold

# CELL ********************

#Reads the silver table
df_gold = spark.read.table("silver_fireballs").toPandas()

#creating the gold dataframe
df_gold = df_gold[["date", "energy", "impact_e", "alt", "vel", "lat_signed", "lon_signed"]]

#Renaming the columns and mapping the fields
df_gold = df_gold.rename(columns={"energy": "radiated_energy", "impact_e": "impact_energy_kt", "alt": "altitude_km", "vel": "velocity_km_s", "lat_signed": "latitude", "lon_signed": "longitude"})

#adding a year column
df_gold["year"] = df_gold["date"].dt.year

#adding a hiroshima equivlant column
df_gold["hiroshima"] = df_gold["impact_energy_kt"] /15

#creating an energy band column and using cut to identify where each band starts and ends
df_gold["energy_band"] = pd.cut(df_gold['impact_energy_kt'],bins=[0,1,10,float('inf')], labels=["Under 1 kt","1–10 kt","Over 10 kt"])
df_gold["energy_band_order"] = df_gold["energy_band"].map({"Under 1 kt": 1, "1–10 kt": 2, "Over 10 kt": 3}).astype(int)

#checking it matches total fireballs
df_gold_energy = df_gold["energy_band"].value_counts()
print(df_gold_energy)
print(df_gold_energy.sum())

display(df_gold)

#Saving as a new table
spark.createDataFrame(df_gold).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_fireballs")

gold_check = spark.read.table("gold_fireballs")

if gold_check.count() == len(df_gold):
    print("Gold row count check: PASS")
else:
    print("Gold row count check: FAIL")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
