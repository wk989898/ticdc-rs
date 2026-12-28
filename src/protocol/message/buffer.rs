//! Reuse owned output buffers after frame assembly or broker acknowledgement.
//! No pool borrow spans serialization, callbacks or an async suspension point.
use std::cell::RefCell;

const SLOTS: usize = 8;
const LIMITS: [usize; 4] = [512, 2048, 8192, 65536];

thread_local! {
    // Bound retained capacity per worker, independent of sink and table count.
    static POOL: RefCell<[Vec<Vec<u8>>; LIMITS.len()]> = const {
        RefCell::new([const {Vec::new()}; LIMITS.len()])
    };
}

pub(crate) fn take(capacity: usize) -> Vec<u8> {
    if let Some(index) = LIMITS.iter().position(|&n| capacity <= n) {
        if let Some(mut vec) = POOL.with_borrow_mut(|bins| bins[index].pop()) {
            vec.reserve(capacity);
            return vec;
        }
    }
    Vec::with_capacity(capacity)
}

pub(crate) fn recycle(mut vec: Vec<u8>) {
    if vec.capacity() < 64 {
        return;
    }
    if let Some(index) = LIMITS.iter().position(|&n| vec.capacity() <= n) {
        POOL.with_borrow_mut(|bins| {
            if bins[index].len() < SLOTS {
                vec.clear();
                bins[index].push(vec);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuse_is_empty_bounded_and_separated_by_size() {
        std::thread::spawn(|| {
            let first = vec![42; 256];
            let ptr = first.as_ptr();
            recycle(first);
            let next = take(128);
            assert_eq!(next.as_ptr(), ptr);
            assert!(next.is_empty());
            recycle(vec![0; 65537]);
            for _ in 0..SLOTS + 2 {
                recycle(vec![1; 1024]);
            }
            POOL.with_borrow(|bins| assert_eq!(bins.each_ref().map(Vec::len), [0, SLOTS, 0, 0]));
            assert!(take(2048).capacity() >= 2048);
        })
        .join()
        .unwrap();
    }
}
