fn main() {
    // `Py_3_12` and friends gate the str readiness call that Python 3.11 needs.
    pyo3_build_config::use_pyo3_cfgs();
    // macOS resolves the interpreter's symbols at load time instead of
    // linking libpython.
    pyo3_build_config::add_extension_module_link_args();
}
