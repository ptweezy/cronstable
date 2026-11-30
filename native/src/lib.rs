//! Rust ports of four pure cronstable functions.
//!
//! `cronstable._json` and `cronstable.tui` replace their Python functions
//! with these when the extension is built (see `native/README.md`). Each
//! port takes a small, immutable binding object as its first argument, and
//! the Python module binds it with `functools.partial`. The binding holds
//! the original Python function and the constants the port reads.
//!
//! A port decides the inputs it fully understands, which are exact built-in
//! types, and passes every other input to the original Python function.
//! The JSON gates go further: they never raise on their own. When a value
//! breaks a rule, or has a type the Python dispatch must see (a subclass or
//! an unknown type), the gate passes the whole input to the original
//! function, which raises the same exception with the same message. A gate
//! called in any form other than `gate(obj)` or `gate(obj, depth)` passes
//! the call to the original function too.

use std::collections::HashMap;
use std::ffi::{c_int, c_void};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Mutex, PoisonError};

use pyo3::exceptions::{PyMemoryError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::string::PyStringData;
use pyo3::types::{PyBool, PyByteArray, PyBytes, PyDict, PyInt, PyString, PyTuple};

/// The largest depth bound a gate accepts. The walks recurse once per
/// nesting level, so this also caps their stack use; cronstable's own bound
/// (`cronstable._json.MAX_DEPTH`) is 128.
const MAX_WALK_DEPTH: usize = 256;

fn check_walk_depth(max_depth: usize) -> PyResult<()> {
    if max_depth > MAX_WALK_DEPTH {
        return Err(PyValueError::new_err(format!(
            "max_depth {max_depth} is above the native walk's limit of {MAX_WALK_DEPTH}"
        )));
    }
    Ok(())
}

/// The walk's starting depth when the call is `gate(obj)` or
/// `gate(obj, depth)` with an exact non-negative `int`. Any other form (a
/// keyword, `None`, an extra argument) returns `None`, and the Python
/// function handles the call its own way.
fn start_depth(rest: &Bound<'_, PyTuple>, options: Option<&Bound<'_, PyDict>>) -> Option<usize> {
    if options.is_some_and(|options| !options.is_empty()) {
        return None;
    }
    match rest.len() {
        0 => Some(0),
        1 => {
            let depth = rest.get_item(0).ok()?;
            if depth.is_exact_instance_of::<PyInt>() {
                depth.extract().ok()
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Call the original Python gate with the arguments the port received.
fn call_gate(
    py: Python<'_>,
    fallback: &Py<PyAny>,
    obj: &Bound<'_, PyAny>,
    rest: &Bound<'_, PyTuple>,
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<Py<PyAny>> {
    let mut args = Vec::with_capacity(rest.len() + 1);
    args.push(obj.clone());
    args.extend(rest.iter());
    let args = PyTuple::new(py, args)?;
    Ok(fallback.bind(py).call(args, options)?.unbind())
}

fn is_surrogate(code_point: u32) -> bool {
    (0xD800..=0xDFFF).contains(&code_point)
}

/// Whether an exact `str` holds no surrogate code point (U+D800 to U+DFFF),
/// the condition `cronstable._json._SURROGATES` tests.
///
/// # Safety
///
/// The GIL must be held, and `text` must point to an exact `str`.
unsafe fn no_surrogates(text: *mut ffi::PyObject) -> bool {
    unsafe {
        #[cfg(not(Py_3_12))]
        {
            #[allow(deprecated)]
            if ffi::PyUnicode_READY(text) != 0 {
                ffi::PyErr_Clear();
                return false;
            }
        }
        let kind = ffi::PyUnicode_KIND(text);
        if kind == ffi::PyUnicode_1BYTE_KIND {
            // ASCII or Latin-1: a one-byte string tops out at U+00FF
            return true;
        }
        let len = ffi::PyUnicode_GET_LENGTH(text) as usize;
        let data = ffi::PyUnicode_DATA(text);
        match kind {
            ffi::PyUnicode_2BYTE_KIND => !std::slice::from_raw_parts(data.cast::<u16>(), len)
                .iter()
                .any(|&unit| is_surrogate(u32::from(unit))),
            ffi::PyUnicode_4BYTE_KIND => !std::slice::from_raw_parts(data.cast::<u32>(), len)
                .iter()
                .any(|&unit| is_surrogate(unit)),
            _ => false,
        }
    }
}

/// Whether an exact `int` lies in `[min, max]`. The constructor of
/// [`PortableGate`] keeps the window inside `[-(2**63), 2**64 - 1]`, so a
/// value outside that range is outside the window too.
///
/// # Safety
///
/// The GIL must be held, and `obj` must point to an exact `int`.
unsafe fn int_in_window(obj: *mut ffi::PyObject, min: i128, max: i128) -> bool {
    unsafe {
        let mut overflow: c_int = 0;
        let narrow = ffi::PyLong_AsLongLongAndOverflow(obj, &mut overflow);
        let value = match overflow {
            0 => {
                if narrow == -1 && !ffi::PyErr_Occurred().is_null() {
                    ffi::PyErr_Clear();
                    return false;
                }
                i128::from(narrow)
            }
            1 => {
                let wide = ffi::PyLong_AsUnsignedLongLong(obj);
                if wide == u64::MAX && !ffi::PyErr_Occurred().is_null() {
                    // above 2**64 - 1
                    ffi::PyErr_Clear();
                    return false;
                }
                i128::from(wide)
            }
            // below -(2**63)
            _ => return false,
        };
        min <= value && value <= max
    }
}

// ------------------------------------------------------- ensure_portable

/// The binding for [`ensure_portable`]: the Python gate and the constants
/// it enforces (`MAX_DEPTH`, `_INT_MIN` and `_INT_MAX`).
#[pyclass(frozen, module = "cronstable._native")]
pub struct PortableGate {
    fallback: Py<PyAny>,
    max_depth: usize,
    int_min: i128,
    int_max: i128,
}

#[pymethods]
impl PortableGate {
    #[new]
    fn new(fallback: Py<PyAny>, max_depth: usize, int_min: i128, int_max: i128) -> PyResult<Self> {
        check_walk_depth(max_depth)?;
        if int_min < i128::from(i64::MIN) || int_max > i128::from(u64::MAX) || int_min > int_max {
            return Err(PyValueError::new_err(
                "the integer window must lie within [-(2**63), 2**64 - 1]",
            ));
        }
        Ok(Self {
            fallback,
            max_depth,
            int_min,
            int_max,
        })
    }
}

/// `cronstable._json.ensure_portable(obj, _depth=0)`.
#[pyfunction]
#[pyo3(signature = (gate, obj, *rest, **options))]
fn ensure_portable(
    py: Python<'_>,
    gate: &Bound<'_, PortableGate>,
    obj: &Bound<'_, PyAny>,
    rest: &Bound<'_, PyTuple>,
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<Py<PyAny>> {
    let gate = gate.get();
    if let Some(depth) = start_depth(rest, options) {
        // SAFETY: the GIL is held, and the walk runs no Python code, so
        // nothing can change the document while the walk reads it.
        if unsafe { portable(obj.as_ptr(), depth, gate) } {
            return Ok(py.None());
        }
    }
    call_gate(py, &gate.fallback, obj, rest, options)
}

/// Whether `obj` passes every portability rule, judged from exact built-in
/// types alone. `false` means the Python gate decides.
///
/// # Safety
///
/// The GIL must be held, and `obj` must point to a live object.
unsafe fn portable(obj: *mut ffi::PyObject, depth: usize, gate: &PortableGate) -> bool {
    unsafe {
        let kind = ffi::Py_TYPE(obj);
        if kind == &raw mut ffi::PyUnicode_Type {
            no_surrogates(obj)
        } else if kind == &raw mut ffi::PyLong_Type {
            int_in_window(obj, gate.int_min, gate.int_max)
        } else if kind == &raw mut ffi::PyFloat_Type {
            ffi::PyFloat_AS_DOUBLE(obj).is_finite()
        } else if kind == &raw mut ffi::PyDict_Type {
            if depth >= gate.max_depth {
                return false;
            }
            let mut pos: ffi::Py_ssize_t = 0;
            let mut key = std::ptr::null_mut();
            let mut value = std::ptr::null_mut();
            while ffi::PyDict_Next(obj, &mut pos, &mut key, &mut value) != 0 {
                if ffi::Py_TYPE(key) != &raw mut ffi::PyUnicode_Type
                    || !no_surrogates(key)
                    || !portable(value, depth + 1, gate)
                {
                    return false;
                }
            }
            true
        } else if kind == &raw mut ffi::PyList_Type {
            if depth >= gate.max_depth {
                return false;
            }
            for i in 0..ffi::PyList_GET_SIZE(obj) {
                if !portable(ffi::PyList_GET_ITEM(obj, i), depth + 1, gate) {
                    return false;
                }
            }
            true
        } else if kind == &raw mut ffi::PyTuple_Type {
            if depth >= gate.max_depth {
                return false;
            }
            for i in 0..ffi::PyTuple_GET_SIZE(obj) {
                if !portable(ffi::PyTuple_GET_ITEM(obj, i), depth + 1, gate) {
                    return false;
                }
            }
            true
        } else {
            kind == &raw mut ffi::PyBool_Type || obj == ffi::Py_None()
        }
    }
}

// --------------------------------------------------------- _ensure_finite

/// The binding for [`ensure_finite`]: the Python gate and `MAX_DEPTH`.
#[pyclass(frozen, module = "cronstable._native")]
pub struct FiniteGate {
    fallback: Py<PyAny>,
    max_depth: usize,
}

#[pymethods]
impl FiniteGate {
    #[new]
    fn new(fallback: Py<PyAny>, max_depth: usize) -> PyResult<Self> {
        check_walk_depth(max_depth)?;
        Ok(Self {
            fallback,
            max_depth,
        })
    }
}

/// `cronstable._json._ensure_finite(obj, _depth=0)`.
#[pyfunction]
#[pyo3(signature = (gate, obj, *rest, **options))]
fn ensure_finite(
    py: Python<'_>,
    gate: &Bound<'_, FiniteGate>,
    obj: &Bound<'_, PyAny>,
    rest: &Bound<'_, PyTuple>,
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<Py<PyAny>> {
    let gate = gate.get();
    if let Some(depth) = start_depth(rest, options) {
        // SAFETY: as in `ensure_portable`.
        if unsafe { finite(obj.as_ptr(), depth, gate.max_depth) } {
            return Ok(py.None());
        }
    }
    call_gate(py, &gate.fallback, obj, rest, options)
}

/// Whether `obj` holds no non-finite float and nests no deeper than the
/// bound, judged from exact built-in types alone. `false` means the Python
/// gate decides.
///
/// # Safety
///
/// The GIL must be held, and `obj` must point to a live object.
unsafe fn finite(obj: *mut ffi::PyObject, depth: usize, max_depth: usize) -> bool {
    unsafe {
        let kind = ffi::Py_TYPE(obj);
        if kind == &raw mut ffi::PyFloat_Type {
            ffi::PyFloat_AS_DOUBLE(obj).is_finite()
        } else if kind == &raw mut ffi::PyUnicode_Type
            || kind == &raw mut ffi::PyLong_Type
            || kind == &raw mut ffi::PyBool_Type
            || obj == ffi::Py_None()
        {
            true
        } else if kind == &raw mut ffi::PyDict_Type {
            if depth >= max_depth {
                return false;
            }
            let mut pos: ffi::Py_ssize_t = 0;
            let mut key = std::ptr::null_mut();
            let mut value = std::ptr::null_mut();
            while ffi::PyDict_Next(obj, &mut pos, &mut key, &mut value) != 0 {
                if !finite(value, depth + 1, max_depth) {
                    return false;
                }
            }
            true
        } else if kind == &raw mut ffi::PyList_Type {
            if depth >= max_depth {
                return false;
            }
            for i in 0..ffi::PyList_GET_SIZE(obj) {
                if !finite(ffi::PyList_GET_ITEM(obj, i), depth + 1, max_depth) {
                    return false;
                }
            }
            true
        } else if kind == &raw mut ffi::PyTuple_Type {
            if depth >= max_depth {
                return false;
            }
            for i in 0..ffi::PyTuple_GET_SIZE(obj) {
                if !finite(ffi::PyTuple_GET_ITEM(obj, i), depth + 1, max_depth) {
                    return false;
                }
            }
            true
        } else {
            false
        }
    }
}

// ------------------------------------------------------ _has_wide_int_run

/// The binding for [`has_wide_int_run`]: the Python prescan and the length
/// of `cronstable._json._RUN19`.
#[pyclass(frozen, module = "cronstable._native")]
pub struct DigitRun {
    fallback: Py<PyAny>,
    run: usize,
}

#[pymethods]
impl DigitRun {
    #[new]
    fn new(fallback: Py<PyAny>, run: usize) -> Self {
        Self { fallback, run }
    }
}

/// `cronstable._json._has_wide_int_run(data)` for `bytes` and `bytearray`.
/// A `str` goes to the Python function, whose regex matches every Unicode
/// decimal digit, and so does any other buffer.
#[pyfunction]
fn has_wide_int_run(
    py: Python<'_>,
    scan: &Bound<'_, DigitRun>,
    data: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    let scan = scan.get();
    let found = if data.is_exact_instance_of::<PyBytes>() {
        // SAFETY: the type was just checked.
        let bytes = unsafe { data.cast_unchecked::<PyBytes>() };
        digit_run(bytes.as_bytes(), scan.run)
    } else if data.is_exact_instance_of::<PyByteArray>() {
        // SAFETY: the type was just checked, and the scan runs no Python
        // code, so nothing can resize or write the buffer while it is
        // borrowed.
        let array = unsafe { data.cast_unchecked::<PyByteArray>() };
        digit_run(unsafe { array.as_bytes() }, scan.run)
    } else {
        return Ok(scan.fallback.bind(py).call1((data,))?.unbind());
    };
    Ok(PyBool::new(py, found).to_owned().into_any().unbind())
}

/// Whether `data` holds `run` ASCII digits in a row.
///
/// A run that starts anywhere in `[start, start + run)` covers the window's
/// last byte, so a non-digit there rules out the whole window; otherwise
/// the scan walks back to the nearest non-digit and restarts after it.
/// Typical JSON has few long digit runs, so most windows cost one byte.
fn digit_run(data: &[u8], run: usize) -> bool {
    if run == 0 {
        return true;
    }
    let mut start = 0;
    while start + run <= data.len() {
        let last = start + run - 1;
        if !data[last].is_ascii_digit() {
            start = last + 1;
            continue;
        }
        let mut probe = last;
        loop {
            if probe == start {
                return true;
            }
            probe -= 1;
            if !data[probe].is_ascii_digit() {
                start = probe + 1;
                break;
            }
        }
    }
    false
}

// ----------------------------------------------------------- cut_to_width

const ESC: u32 = 0x1B;
const UNKNOWN_WIDTH: u8 = u8::MAX;
/// Entries kept for code points above U+FFFF before the table is cleared,
/// matching the cap on `cronstable.tui._CHAR_W`: log lines come from job
/// output, so the key set is job-controlled.
const ASTRAL_CACHE_MAX: usize = 4096;

/// The binding for [`cut_to_width`]: the Python function, the
/// `char_width` it measures non-ASCII characters with, and `RESET`.
///
/// Character widths come from the interpreter's own `unicodedata` through
/// `char_width`, so they match the pure-Python result on every Python
/// version. This binding keeps them in its own table (`char_width` is a
/// pure function), which plays the role of `_CHAR_W`.
#[pyclass(frozen, module = "cronstable._native")]
pub struct RowCutter {
    fallback: Py<PyAny>,
    char_width: Py<PyAny>,
    reset: Py<PyString>,
    reset_bytes: Box<[u8]>,
    bmp_widths: Box<[AtomicU8]>,
    astral_widths: Mutex<HashMap<u32, u8>>,
}

#[pymethods]
impl RowCutter {
    #[new]
    fn new(
        fallback: Py<PyAny>,
        char_width: Py<PyAny>,
        reset: Bound<'_, PyString>,
    ) -> PyResult<Self> {
        let text = reset.to_str()?;
        if !text.is_ascii() {
            return Err(PyValueError::new_err("RESET must be ASCII"));
        }
        let reset_bytes = text.as_bytes().into();
        Ok(Self {
            fallback,
            char_width,
            reset: reset.unbind(),
            reset_bytes,
            bmp_widths: (0..=0xFFFF).map(|_| AtomicU8::new(UNKNOWN_WIDTH)).collect(),
            astral_widths: Mutex::new(HashMap::new()),
        })
    }
}

impl RowCutter {
    /// The display width of `code_point`, from the table or from
    /// `char_width`. `None` means `char_width` raised or returned something
    /// other than a small `int`; the caller then hands the whole row to the
    /// Python function, which reaches the same outcome on its own.
    fn width_of(&self, py: Python<'_>, code_point: u32) -> Option<usize> {
        if let Some(slot) = self.bmp_widths.get(code_point as usize) {
            let known = slot.load(Ordering::Relaxed);
            if known != UNKNOWN_WIDTH {
                return Some(usize::from(known));
            }
            let width = self.ask_char_width(py, code_point)?;
            slot.store(width, Ordering::Relaxed);
            return Some(usize::from(width));
        }
        let lookup = |widths: &HashMap<u32, u8>| widths.get(&code_point).copied();
        let cached = lookup(
            &self
                .astral_widths
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        if let Some(known) = cached {
            return Some(usize::from(known));
        }
        // the table lock is released while Python runs
        let width = self.ask_char_width(py, code_point)?;
        let mut widths = self
            .astral_widths
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if widths.len() >= ASTRAL_CACHE_MAX {
            widths.clear();
        }
        widths.insert(code_point, width);
        Some(usize::from(width))
    }

    fn ask_char_width(&self, py: Python<'_>, code_point: u32) -> Option<u8> {
        let ordinal = c_int::try_from(code_point).ok()?;
        // SAFETY: PyUnicode_FromOrdinal returns a new reference or NULL
        // with an exception set.
        let character =
            unsafe { Bound::from_owned_ptr_or_err(py, ffi::PyUnicode_FromOrdinal(ordinal)) }
                .ok()?;
        let width: u8 = self
            .char_width
            .bind(py)
            .call1((character,))
            .ok()?
            .extract()
            .ok()?;
        (width != UNKNOWN_WIDTH).then_some(width)
    }
}

/// A code unit of a `str` in one of CPython's three storage kinds.
trait Unit: Copy {
    const KIND: std::ffi::c_uint;
    fn code_point(self) -> u32;
    fn from_ascii(byte: u8) -> Self;
}

impl Unit for u8 {
    const KIND: std::ffi::c_uint = ffi::PyUnicode_1BYTE_KIND;
    fn code_point(self) -> u32 {
        u32::from(self)
    }
    fn from_ascii(byte: u8) -> Self {
        byte
    }
}

impl Unit for u16 {
    const KIND: std::ffi::c_uint = ffi::PyUnicode_2BYTE_KIND;
    fn code_point(self) -> u32 {
        u32::from(self)
    }
    fn from_ascii(byte: u8) -> Self {
        u16::from(byte)
    }
}

impl Unit for u32 {
    const KIND: std::ffi::c_uint = ffi::PyUnicode_4BYTE_KIND;
    fn code_point(self) -> u32 {
        self
    }
    fn from_ascii(byte: u8) -> Self {
        u32::from(byte)
    }
}

/// `cronstable.tui.cut_to_width(row, width)`.
#[pyfunction]
fn cut_to_width<'py>(
    py: Python<'py>,
    cutter: &Bound<'py, RowCutter>,
    row: &Bound<'py, PyAny>,
    width: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let cutter = cutter.get();
    if let Some(cut) = cut_natively(py, cutter, row, width)? {
        return Ok(cut);
    }
    cutter.fallback.bind(py).call1((row, width))
}

/// The cut of an exact `str` row to an exact `int` width. `None` hands the
/// call to the Python function.
fn cut_natively<'py>(
    py: Python<'py>,
    cutter: &RowCutter,
    row: &Bound<'py, PyAny>,
    width: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    if !row.is_exact_instance_of::<PyString>() || !width.is_exact_instance_of::<PyInt>() {
        return Ok(None);
    }
    let Ok(cells) = width.extract::<i64>() else {
        return Ok(None);
    };
    if cells <= 0 {
        return Ok(Some(cutter.reset.bind(py).clone().into_any()));
    }
    let Ok(cells) = usize::try_from(cells) else {
        return Ok(None);
    };
    // SAFETY: the type was just checked.
    let text = unsafe { row.cast_unchecked::<PyString>() };
    // SAFETY: the caller holds `row` for the whole call and a `str` is
    // immutable, so the slice stays valid even while `char_width` runs.
    match unsafe { text.data() } {
        Ok(PyStringData::Ucs1(units)) => cut_row(py, cutter, units, cells, units.is_ascii()),
        Ok(PyStringData::Ucs2(units)) => cut_row(py, cutter, units, cells, false),
        Ok(PyStringData::Ucs4(units)) => cut_row(py, cutter, units, cells, false),
        Err(_) => Ok(None),
    }
}

/// Cut `row` to `width` cells, as `cut_to_width` does, and build the result
/// in the row's own storage kind. `None` hands the row to Python.
fn cut_row<'py, T: Unit>(
    py: Python<'py>,
    cutter: &RowCutter,
    row: &[T],
    width: usize,
    ascii: bool,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    // A typical cut keeps about `width` cells of text plus some SGR runs.
    // The row bounds what the loop copies, and the padding reserves its
    // own room below, so neither can turn a huge width into an abort.
    let mut out: Vec<T> = Vec::new();
    let typical = width.saturating_mul(2).saturating_add(64);
    if out.try_reserve(row.len().min(typical)).is_err() {
        return Err(PyMemoryError::new_err(()));
    }
    let len = row.len();
    let mut used = 0;
    let mut idx = 0;
    while idx < len && used < width {
        if row[idx].code_point() == ESC {
            // SGR runs are copied (they take no cells); every other escape
            // is dropped.
            if let Some(end) = sgr_run_end(row, idx) {
                out.extend_from_slice(&row[idx..end]);
                idx = end;
            } else {
                idx = ansi_end(row, idx).max(idx + 1);
            }
            continue;
        }
        let end = row[idx..]
            .iter()
            .position(|unit| unit.code_point() == ESC)
            .map_or(len, |offset| idx + offset);
        let chunk = &row[idx..end];
        if ascii || chunk.iter().all(|unit| unit.code_point() < 0x80) {
            // every ASCII character, C0 included, is one cell
            let room = width - used;
            if chunk.len() <= room {
                out.extend_from_slice(chunk);
                used += chunk.len();
                idx = end;
                continue;
            }
            out.extend_from_slice(&chunk[..room]);
            used = width;
            break;
        }
        let mut taken = 0;
        let mut whole = true;
        for unit in chunk {
            if used >= width {
                // a zero-width mark at the edge is cut
                whole = false;
                break;
            }
            let code_point = unit.code_point();
            let cells = if (0x20..=0x7E).contains(&code_point) {
                1
            } else {
                match cutter.width_of(py, code_point) {
                    Some(cells) => cells,
                    None => return Ok(None),
                }
            };
            if used + cells > width {
                whole = false;
                break;
            }
            used += cells;
            taken += 1;
        }
        if whole {
            out.extend_from_slice(chunk);
            idx = end;
            continue;
        }
        out.extend_from_slice(&chunk[..taken]);
        break;
    }
    // Python builds `" " * (width - used)` here and raises MemoryError when
    // it can't; a failed reservation does the same.
    let pad = width - used;
    let tail = pad.checked_add(cutter.reset_bytes.len());
    if tail.is_none_or(|n| out.try_reserve_exact(n).is_err()) {
        return Err(PyMemoryError::new_err(()));
    }
    out.extend(std::iter::repeat_n(T::from_ascii(b' '), pad));
    out.extend(cutter.reset_bytes.iter().map(|&byte| T::from_ascii(byte)));
    let size = ffi::Py_ssize_t::try_from(out.len()).map_err(|_| PyMemoryError::new_err(()))?;
    // SAFETY: `out` holds `size` units of the declared kind, and
    // PyUnicode_FromKindAndData copies them into a new reference or
    // returns NULL with an exception set.
    let text = unsafe {
        Bound::from_owned_ptr_or_err(
            py,
            ffi::PyUnicode_FromKindAndData(T::KIND as c_int, out.as_ptr().cast::<c_void>(), size),
        )
    }?;
    Ok(Some(text))
}

/// The end of the run of SGR tokens at `start`, as
/// `re.compile(r"(?:\x1b\[[0-9;]*m)+").match(row, start)` finds it.
fn sgr_run_end<T: Unit>(row: &[T], start: usize) -> Option<usize> {
    let len = row.len();
    let mut end = start;
    while end + 1 < len && row[end].code_point() == ESC && row[end + 1].code_point() == 0x5B {
        let mut probe = end + 2;
        while probe < len && matches!(row[probe].code_point(), 0x30..=0x39 | 0x3B) {
            probe += 1;
        }
        if probe < len && row[probe].code_point() == 0x6D {
            end = probe + 1;
        } else {
            break;
        }
    }
    (end > start).then_some(end)
}

/// The end of the escape sequence at `start` (an ESC), as
/// `cronstable.tui._ANSI_RE.match(row, start)` finds it. The regex tries its
/// alternatives in order, and its last alternative is empty, so it always
/// matches at least the ESC.
fn ansi_end<T: Unit>(row: &[T], start: usize) -> usize {
    let len = row.len();
    let at = |i: usize| row[i].code_point();
    let next = start + 1;
    if next >= len {
        return next;
    }
    match at(next) {
        // CSI: [0-?]* [ -/]* [@-~]. When the final byte is missing, the
        // ESC+final alternative takes the '[' itself as its final byte.
        0x5B => {
            let mut probe = next + 1;
            while probe < len && (0x30..=0x3F).contains(&at(probe)) {
                probe += 1;
            }
            while probe < len && (0x20..=0x2F).contains(&at(probe)) {
                probe += 1;
            }
            if probe < len && (0x40..=0x7E).contains(&at(probe)) {
                probe + 1
            } else {
                next + 1
            }
        }
        // OSC: [^BEL ESC]*, then BEL or ESC '\' when present
        0x5D => {
            let mut probe = next + 1;
            while probe < len && at(probe) != 0x07 && at(probe) != ESC {
                probe += 1;
            }
            if probe < len && at(probe) == 0x07 {
                probe + 1
            } else if probe + 1 < len && at(probe) == ESC && at(probe + 1) == 0x5C {
                probe + 2
            } else {
                probe
            }
        }
        // DCS, SOS, PM, APC: [^ESC]*, then ESC '\' when present
        0x50 | 0x58 | 0x5E | 0x5F => {
            let mut probe = next + 1;
            while probe < len && at(probe) != ESC {
                probe += 1;
            }
            if probe + 1 < len && at(probe + 1) == 0x5C {
                probe + 2
            } else {
                probe
            }
        }
        // ESC, intermediates [ -/]*, final [0-~]; or the bare ESC
        _ => {
            let mut probe = next;
            while probe < len && (0x20..=0x2F).contains(&at(probe)) {
                probe += 1;
            }
            if probe < len && (0x30..=0x7E).contains(&at(probe)) {
                probe + 1
            } else {
                next
            }
        }
    }
}

/// Rust ports of four pure cronstable functions. See `native/README.md`.
#[pymodule(gil_used = true)]
mod _native {
    #[pymodule_export]
    use super::{
        DigitRun, FiniteGate, PortableGate, RowCutter, cut_to_width, ensure_finite,
        ensure_portable, has_wide_int_run,
    };
}

#[cfg(test)]
mod tests {
    use super::{ansi_end, digit_run, sgr_run_end};

    fn units(text: &str) -> Vec<u32> {
        text.chars().map(u32::from).collect()
    }

    #[test]
    fn digit_runs() {
        assert!(digit_run(b"", 0));
        assert!(!digit_run(b"", 19));
        assert!(digit_run(b"1234567890123456789", 19));
        assert!(!digit_run(b"123456789012345678", 19));
        assert!(digit_run(b"x1234567890123456789", 19));
        assert!(!digit_run(b"123456789x123456789x", 19));
        assert!(digit_run(b"{\"a\":12,\"b\":-12345678901234567890}", 19));
    }

    #[test]
    fn sgr_runs() {
        assert_eq!(sgr_run_end(&units("\x1b[31mx"), 0), Some(5));
        assert_eq!(sgr_run_end(&units("\x1b[1;2m\x1b[0mx"), 0), Some(10));
        assert_eq!(sgr_run_end(&units("\x1b[31m\x1b[2J"), 0), Some(5));
        assert_eq!(sgr_run_end(&units("\x1b[31"), 0), None);
        assert_eq!(sgr_run_end(&units("\x1b]0;t\x07"), 0), None);
    }

    #[test]
    fn ansi_sequences() {
        let end = |text: &str| ansi_end(&units(text), 0);
        assert_eq!(end("\x1b"), 1);
        assert_eq!(end("\x1b[2J"), 4);
        assert_eq!(end("\x1b[?25h"), 6);
        assert_eq!(end("\x1b[12"), 2);
        assert_eq!(end("\x1b]0;title\x07x"), 10);
        assert_eq!(end("\x1b]0;title\x1b\\x"), 11);
        assert_eq!(end("\x1b]0;title\x1bx"), 9);
        assert_eq!(end("\x1bPq#0\x1b\\"), 7);
        assert_eq!(end("\x1b(B"), 3);
        assert_eq!(end("\x1b7"), 2);
        assert_eq!(end("\x1b \x01"), 1);
        assert_eq!(end("\x1b\x1b[0m"), 1);
    }
}
