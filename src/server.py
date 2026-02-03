import grpc
from concurrent import futures
import station_pb2
import station_pb2_grpc
from cassandra.cluster import Cluster, NoHostAvailable
from cassandra.query import ConsistencyLevel
from cassandra import Unavailable
from cassandra.connection import ConnectionShutdown
from pyspark.sql import SparkSession
from pyspark.sql.functions import substring, col, trim
import os

class StationService(station_pb2_grpc.StationServicer):
    def __init__(self):
        # TODO: create schema for weather data; 
        # TODO: load station data from ghcnd-stations.txt; 

        # ============ Server Stated Successfully =============
        project_prefix = os.environ.get('PROJECT', 'p6')
        
        contact_points = [f'{project_prefix}-db-{i}' for i in range(1, 4)]
        
        self.cluster = Cluster(contact_points=contact_points)
        self.session = self.cluster.connect()

        self.session.execute("DROP KEYSPACE IF EXISTS weather")
        self.session.execute("""
            CREATE KEYSPACE weather
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}
        """)

        self.session.execute("USE weather")
        self.session.execute("""
            CREATE TYPE weather.station_record (
                tmin int,
                tmax int
            )
        """)

        self.session.execute("""
            CREATE TABLE weather.stations (
                id text,
                date date,
                name text static,
                record station_record,
                PRIMARY KEY (id, date)
            ) WITH CLUSTERING ORDER BY (date ASC)
        """)

        self.spark = SparkSession.builder.appName("p6").getOrCreate()
        
        stations_df = self.spark.read.text("/src/ghcnd-stations.txt")
        stations_df = stations_df.select(
            substring(col("value"), 1, 11).alias("id"),
            substring(col("value"), 39, 2).alias("state"),
            substring(col("value"), 42, 30).alias("name")
        )
        wi_stations = stations_df.filter(col("state") == "WI")

        for row in wi_stations.collect():
            station_id = row['id'].strip()
            station_name = row['name'].strip()

            self.session.execute(
                "INSERT INTO weather.stations (id, name) VALUES (%s, %s)",
                (station_id, station_name)
            )
        
        self.insert_temp_prepared = self.session.prepare(
            """
            INSERT INTO weather.stations (id, date, record)
            VALUES (?, ?, {tmin: ?, tmax: ?})
            """
        )
        self.insert_temp_prepared.consistency_level = ConsistencyLevel.ONE

        self.select_max_strong_prepared = self.session.prepare(
            """
            SELECT MAX(record.tmax) as max_tmax
            FROM weather.stations
            WHERE id = ?
            """
        )
        self.select_max_strong_prepared.consistency_level = ConsistencyLevel.THREE

        self.select_max_available_prepared = self.session.prepare(
            """
            SELECT MAX(record.tmax) as max_tmax
            FROM weather.stations
            WHERE id = ?
            """
        )
        self.select_max_available_prepared.consistency_level = ConsistencyLevel.ONE
        
        # ============ Server Stated Successfully =============
        print("Server started") # Don't delete this line!
        
    
    def StationSchema(self, request, context):
        try:
            
            result = self.session.execute("DESCRIBE TABLE weather.stations")
            create_statement = result.one().create_statement
            
            return station_pb2.StationSchemaReply(schema=create_statement, error="")
        except Exception as e:
            return station_pb2.StationSchemaReply(schema="", error=str(e))

    def StationName(self, request, context):
        try:
            result = self.session.execute(
                "SELECT name FROM weather.stations WHERE id = %s LIMIT 1",
                (request.station,)
            )
            
            row = result.one()
            if row:
                return station_pb2.StationNameReply(name=row.name, error="")
            else:
                return station_pb2.StationNameReply(name="", error="Station not found")
        except Exception as e:
            return station_pb2.StationNameReply(name="", error=str(e))

    def RecordTemps(self, request, context):
        try:
            self.session.execute(
                """
                INSERT INTO weather.stations (id, date, record) 
                VALUES (%s, %s, {tmin: %s, tmax: %s})
                """,
                (request.station, request.date, request.tmin, request.tmax)
            )
            
            return station_pb2.RecordTempsReply(error="")
        except Exception as e:
            return station_pb2.RecordTempsReply(error=str(e))

    def StationMax(self, request, context):
        try:
            result = self.session.execute(
                self.select_max_strong_prepared,
                (request.station,)
            )
            
            row = result.one()
            if row and row.max_tmax is not None:
                return station_pb2.StationMaxReply(tmax=row.max_tmax, error="")
            else:
                return station_pb2.StationMaxReply(tmax=-1, error="No data found")
        except (Unavailable, NoHostAvailable, ConnectionShutdown):
            # Fall back to available profile (R=1)
            try:
                result = self.session.execute(
                    self.select_max_available_prepared,
                    (request.station,)
                )
                
                row = result.one()
                if row and row.max_tmax is not None:
                    # Return with fallback indicator
                    return station_pb2.StationMaxReply(tmax=row.max_tmax, error="fallback_to_available")
                else:
                    return station_pb2.StationMaxReply(tmax=-1, error="No data found")
            except (Unavailable, NoHostAvailable, ConnectionShutdown, Exception):
                # Both profiles failed - return unavailable
                return station_pb2.StationMaxReply(tmax=-1, error="unavailable")
        except Exception as e:
            return station_pb2.StationMaxReply(tmax=-1, error=str(e))

def serve():
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=9),
        options=[("grpc.so_reuseport", 0)],
    )
    station_pb2_grpc.add_StationServicer_to_server(StationService(), server)
    server.add_insecure_port('0.0.0.0:5440')
    server.start()
    server.wait_for_termination()

if __name__ == '__main__':
    serve()


