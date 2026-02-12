import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import json

# ---------- Conversion Function ----------
class ConvertUnits(beam.DoFn):
    def process(self, element):
        try:
            data = element
            
            pressure_kpa = data.get("pressure_kpa")
            temperature_c = data.get("temperature_c")

            # Filter safety (extra protection)
            if pressure_kpa is None or temperature_c is None:
                return

            # Convert units
            pressure_psi = pressure_kpa / 6.895
            temperature_f = temperature_c * 1.8 + 32

            # Update record
            data["pressure_psi"] = pressure_psi
            data["temperature_f"] = temperature_f

            yield data

        except Exception as e:
            print("Conversion error:", e)

# ---------- Filter Function ----------
def has_no_missing_fields(data):
    return (
        data.get("pressure_kpa") is not None and
        data.get("temperature_c") is not None
    )

# ---------- Main ----------
def run():

    options = PipelineOptions(
        streaming=True,
        save_main_session=True
    )

    PROJECT = "milestone-1-485721"
    INPUT_TOPIC = f"projects/{PROJECT}/topics/smartmeter_input"
    OUTPUT_TOPIC = f"projects/{PROJECT}/topics/smartmeter_output"
    BUCKET = f"gs://{PROJECT}-bucket"

    with beam.Pipeline(options=options) as p:

        (
            p
            | "Read from PubSub" >> beam.io.ReadFromPubSub(topic=INPUT_TOPIC)
            | "Bytes to String" >> beam.Map(lambda x: x.decode("utf-8"))
            | "Parse JSON" >> beam.Map(json.loads)

            | "Filter None values" >> beam.Filter(has_no_missing_fields)

            | "Convert Units" >> beam.ParDo(ConvertUnits())

            | "Dict to JSON" >> beam.Map(json.dumps)
            | "String to Bytes" >> beam.Map(lambda x: x.encode("utf-8"))

            | "Write to PubSub" >> beam.io.WriteToPubSub(topic=OUTPUT_TOPIC)
        )

if __name__ == "__main__":
    run()
