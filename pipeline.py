from pyspark.sql import SparkSession
from pyspark.sql.functions import col,initcap,lower,regexp_replace,to_date,lit,when,length,concat,substring
import json

spark=SparkSession.builder\
    .appName("HealthcareEligibilityPipeline") \
    .getOrCreate()

# Load partner configuration from json
def load_partner_config(path):
    with open(path,"r") as f:
        return json.load(f)
    
partner_configs=load_partner_config("config/partners.json")


#File reader
def read_partner_file(spark,partner_config):
    '''
    Reads a partner file usign delimiter and options defined in config.
    No partner-specific logic was written or exists.
    '''
    file_cfg=partner_config["file"]

    return (spark.read\
        .option("header",file_cfg["header"])\
        .option("delimiter",file_cfg["delimiter"])\
        .option("mode","PERMISSIVE") \
        .csv(file_cfg["path"])
    )
    

# to inspect data during development
# raw_dfs={}
# for partner_name,cfg in partner_configs.items():
#     df=read_partner_file(spark,cfg)
#     raw_dfs[partner_name]=df
#     print(f"\n Raw data for {partner_name}")
#     df.show(truncate=False)


# Map specific columns to canonical schema
def apply_column_mapping(df,column_mapping):
    for source_col,target_col in column_mapping.items():
        df=df.withColumnRenamed(source_col, target_col)
    return df


# Apply transformations
def apply_transformations(df, partner_code,date_format):
    return(
        df
        .withColumn("first_name", initcap(col("first_name")))
        .withColumn("last_name", initcap(col("last_name")))
        .withColumn("dob",to_date(col("dob"), date_format))
        .withColumn("email", lower(col("email")))
        .withColumn("phone_digits",regexp_replace(col("phone"),r"\D",""))\
        .withColumn(
           "phone",when(length(col("phone_digits")) == 10,
               concat(
                   substring(col("phone_digits"), 1, 3), lit("-"),
                   substring(col("phone_digits"), 4, 3), lit("-"),
                   substring(col("phone_digits"), 7, 4)
               )).otherwise(None)
       ).drop("phone_digits")
        .withColumn("partner_code", lit(partner_code))
        .select(
            "external_id",
            "first_name",
            "last_name",
            "dob",
            "email",
            "phone",
            "partner_code"
        )
    )


#validate required fields
def validate_external_id(df):
    '''
    Drop records missing external_id and logs count.
    '''
    valid_df = df.filter(col("external_id").isNotNull())
    invalid_count = df.filter(col("external_id").isNull()).count()

    if invalid_count > 0:
        print(f"Dropped {invalid_count} records due to missing external_id")

    return valid_df

#Main Function
if __name__=="__main__":
    standardized_dfs = []

    for partner_name, cfg in partner_configs.items():
        raw_df = read_partner_file(spark, cfg)

        mapped_df = apply_column_mapping(
            raw_df,
            cfg["column_mapping"]
        )

        transformed_df = apply_transformations(
            mapped_df,
            cfg["partner_code"],
            cfg["date_format"]
        )
        validated_df=validate_external_id(transformed_df)

        standardized_dfs.append(validated_df)

    #Union all partner datasets into a single unified DF
    final_df = standardized_dfs[0]

    for df in standardized_dfs[1:]:
        final_df = final_df.unionByName(df)

    #Final Output
    final_df.show(truncate=False)
