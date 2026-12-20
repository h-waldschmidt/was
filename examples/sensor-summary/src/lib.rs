wit_bindgen::generate!({ world: "sensor" });

struct Sensor;

impl Guest for Sensor {
    fn summarize(input: Batch) -> Result<Summary, Invalid> {
        let limits = input.limits.low..=input.limits.high;
        if limits.is_empty() {
            return Err(Invalid::ReversedLimits);
        }
        let readings: [i32; 4] = input.readings.into();
        Ok(Summary {
            sensor: input.sensor,
            outside: readings.iter().filter(|v| !limits.contains(*v)).count() as u32,
            sum: readings.into_iter().map(i64::from).sum(),
        })
    }
}

export!(Sensor);
