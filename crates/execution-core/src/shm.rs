use std::sync::atomic::{AtomicU64, Ordering};
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::io::Result;
use memmap2::MmapMut;

pub const SHM_SLOTS: usize = 4096;

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct ShmDepthTick {
    pub sequence:        u64,
    pub ts_ns:           i64,
    pub ltp:             f64,
    pub volume:          f64,
    pub bid1_price:      f64,
    pub bid1_qty:        i64,
    pub ask1_price:      f64,
    pub ask1_qty:        i64,
    pub instrument_key:  [u8; 32],
}

impl Default for ShmDepthTick {
    fn default() -> Self {
        Self {
            sequence: 0,
            ts_ns: 0,
            ltp: 0.0,
            volume: 0.0,
            bid1_price: 0.0,
            bid1_qty: 0,
            ask1_price: 0.0,
            ask1_qty: 0,
            instrument_key: [0; 32],
        }
    }
}

#[repr(C)]
pub struct ShmRingBuffer {
    pub write_cursor: AtomicU64,
    pub padding: [u64; 7], // Align to cache-line boundary
    pub ticks: [ShmDepthTick; SHM_SLOTS],
}

pub struct ShmWriter {
    _file: File,
    mmap: MmapMut,
}

impl ShmWriter {
    pub fn new<P: AsRef<Path>>(path: P) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)?;
        
        let size = std::mem::size_of::<ShmRingBuffer>();
        file.set_len(size as u64)?;

        let mut mmap = unsafe { MmapMut::map_mut(&file)? };

        // Initialize/zero if it's new
        let ptr = mmap.as_mut_ptr() as *mut ShmRingBuffer;
        unsafe {
            if (*ptr).write_cursor.load(Ordering::Acquire) == 0 {
                std::ptr::write_bytes(ptr, 0, 1);
            }
        }

        Ok(Self { _file: file, mmap })
    }

    pub fn write_tick(
        &mut self,
        instrument_key: &str,
        ts_ns: i64,
        ltp: f64,
        volume: f64,
        bid1_price: f64,
        bid1_qty: i64,
        ask1_price: f64,
        ask1_qty: i64,
    ) -> u64 {
        let ptr = self.mmap.as_mut_ptr() as *mut ShmRingBuffer;
        unsafe {
            let cursor = (*ptr).write_cursor.load(Ordering::Acquire);
            let index = (cursor % SHM_SLOTS as u64) as usize;

            let mut key_bytes = [0u8; 32];
            let src = instrument_key.as_bytes();
            let len = src.len().min(32);
            key_bytes[..len].copy_from_slice(&src[..len]);

            let tick = ShmDepthTick {
                sequence: cursor + 1,
                ts_ns,
                ltp,
                volume,
                bid1_price,
                bid1_qty,
                ask1_price,
                ask1_qty,
                instrument_key: key_bytes,
            };

            // Write slot
            (*ptr).ticks[index] = tick;

            // Atomically increment cursor
            (*ptr).write_cursor.store(cursor + 1, Ordering::Release);
            cursor + 1
        }
    }
}

pub struct ShmReader {
    _file: File,
    mmap: MmapMut,
    read_cursor: u64,
}

impl ShmReader {
    pub fn new<P: AsRef<Path>>(path: P) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)?;

        let mmap = unsafe { MmapMut::map_mut(&file)? };

        // Start reading from the current write cursor position to avoid catching old data
        let ptr = mmap.as_ptr() as *const ShmRingBuffer;
        let write_cursor = unsafe { (*ptr).write_cursor.load(Ordering::Acquire) };

        Ok(Self { _file: file, mmap, read_cursor: write_cursor })
    }

    pub fn read_ticks(&mut self) -> Vec<ShmDepthTick> {
        let ptr = self.mmap.as_ptr() as *const ShmRingBuffer;
        let write_cursor = unsafe { (*ptr).write_cursor.load(Ordering::Acquire) };
        let mut results = Vec::new();

        while self.read_cursor < write_cursor {
            let index = (self.read_cursor % SHM_SLOTS as u64) as usize;
            let tick = unsafe { (*ptr).ticks[index] };
            // Verify sequence matches to ensure we didn't read half-written slot
            if tick.sequence == self.read_cursor + 1 {
                results.push(tick);
                self.read_cursor += 1;
            } else {
                // Writer is currently updating this slot, break and retry next time
                break;
            }
        }
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shm_ring_buffer() {
        let temp_dir = std::env::temp_dir();
        let shm_path = temp_dir.join("test_shm_ring_buffer.bin");
        if shm_path.exists() {
            let _ = std::fs::remove_file(&shm_path);
        }

        let mut writer = ShmWriter::new(&shm_path).unwrap();
        let mut reader = ShmReader::new(&shm_path).unwrap();

        // Write 10 ticks
        for i in 0..10 {
            writer.write_tick("NFO|12345", 1000 + i, 100.0 + i as f64, 10.0, 99.0, 100, 101.0, 100);
        }

        let ticks = reader.read_ticks();
        assert_eq!(ticks.len(), 10);
        for (i, t) in ticks.iter().enumerate() {
            assert_eq!(t.sequence, (i + 1) as u64);
            assert_eq!(t.ts_ns, 1000 + i as i64);
            assert_eq!(t.ltp, 100.0 + i as f64);
            
            // Verify key string extraction
            let key_str = std::str::from_utf8(&t.instrument_key)
                .unwrap()
                .trim_end_matches('\0');
            assert_eq!(key_str, "NFO|12345");
        }

        // Write past slot boundary (SHM_SLOTS = 4096)
        for i in 10..4100 {
            writer.write_tick("NFO|12345", 1000 + i, 100.0 + i as f64, 10.0, 99.0, 100, 101.0, 100);
        }

        let ticks_wrap = reader.read_ticks();
        assert_eq!(ticks_wrap.len(), 4090);
        assert_eq!(ticks_wrap.last().unwrap().sequence, 4100);

        let _ = std::fs::remove_file(&shm_path);
    }
}
