import os

from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
from conan.tools.build import check_min_cppstd, stdcpp_library
from conan.tools.cmake import CMake, CMakeDeps, CMakeToolchain, cmake_layout
from conan.tools.files import copy, rmdir


class SluiceConan(ConanFile):
    name = "sluice"
    version = "1.2.0"
    license = "MIT"
    url = "https://github.com/luyoi1/sluice"
    homepage = "https://github.com/luyoi1/sluice"
    description = (
        "Deterministic concurrency, hard memory backpressure, and lock-free "
        "completion queue runtime (C99 ABI + header-only C++17/20 API)"
    )
    topics = ("concurrency", "c99", "cpp17", "cpp20", "coroutines", "backpressure")

    package_type = "library"
    settings = "os", "compiler", "build_type", "arch"
    options = {
        "shared": [True, False],
        "fPIC": [True, False],
        "with_asio": [True, False],
        "with_micro": [True, False],
        "with_net": [True, False],
        "with_telemetry": [True, False],
        "with_coro_ext": [True, False],
        "with_control": [True, False],
        "with_ipc": [True, False],
    }
    default_options = {
        "shared": False,
        "fPIC": True,
        "with_asio": False,
        "with_micro": False,
        "with_net": False,
        "with_telemetry": False,
        "with_coro_ext": False,
        "with_control": False,
        "with_ipc": False,
    }

    def export_sources(self):
        repo_root = os.path.abspath(os.path.join(self.recipe_folder, "..", ".."))
        for pattern in (
            "CMakeLists.txt",
            "LICENSE",
            "cmake/*",
            "include/*",
            "src/*",
            "modules/CMakeLists.txt",
            "modules/*/CMakeLists.txt",
            "modules/*/cmake/*",
            "modules/*/include/*",
            "modules/*/src/*",
        ):
            copy(self, pattern, src=repo_root, dst=self.export_sources_folder)

    def config_options(self):
        if self.settings.os == "Windows":
            self.options.rm_safe("fPIC")

    def configure(self):
        if self.options.shared:
            self.options.rm_safe("fPIC")

    def requirements(self):
        if self.options.with_asio:
            self.requires("asio/1.38.2")

    def validate(self):
        if self.settings.compiler.get_safe("cppstd"):
            if self.options.with_net or self.options.with_coro_ext:
                check_min_cppstd(self, 20)
            else:
                check_min_cppstd(self, 17)
        if self.options.with_net and self.settings.os not in ("Linux", "Macos", "Windows"):
            raise ConanInvalidConfiguration(
                f"Sluice::net supports Linux, Macos, and Windows only (got os={self.settings.os})"
            )
        if self.options.with_ipc and self.settings.os not in ("Linux", "Macos", "Windows"):
            raise ConanInvalidConfiguration(
                f"Sluice::ipc supports Linux, Macos, and Windows only (got os={self.settings.os})"
            )

    def layout(self):
        cmake_layout(self)

    def generate(self):
        if self.options.with_asio:
            deps = CMakeDeps(self)
            deps.generate()
        tc = CMakeToolchain(self)
        tc.variables["SLUICE_BUILD_SHARED"] = bool(self.options.shared)
        tc.variables["SLUICE_BUILD_TESTS"] = False
        tc.variables["SLUICE_BUILD_EXAMPLES"] = False
        tc.variables["SLUICE_BUILD_BENCHMARKS"] = False
        tc.variables["SLUICE_BUILD_ASIO_TESTS"] = False
        tc.variables["SLUICE_BUILD_ASIO_MOCK_TESTS"] = False
        tc.variables["SLUICE_INSTALL"] = True
        tc.variables["SLUICE_ENABLE_ASIO"] = bool(self.options.with_asio)
        tc.variables["SLUICE_BUILD_MODULE_MICRO"] = bool(self.options.with_micro)
        tc.variables["SLUICE_BUILD_MODULE_NET"] = bool(self.options.with_net)
        tc.variables["SLUICE_BUILD_MODULE_TELEMETRY"] = bool(self.options.with_telemetry)
        tc.variables["SLUICE_BUILD_MODULE_CORO_EXT"] = bool(self.options.with_coro_ext)
        tc.variables["SLUICE_BUILD_MODULE_CONTROL"] = bool(self.options.with_control)
        tc.variables["SLUICE_BUILD_MODULE_IPC"] = bool(self.options.with_ipc)
        tc.variables["SLUICE_BUILD_PYTHON"] = False
        tc.generate()

    def build(self):
        cmake = CMake(self)
        cmake.configure()
        cmake.build()

    def package(self):
        copy(
            self,
            "LICENSE",
            src=self.source_folder,
            dst=os.path.join(self.package_folder, "licenses"),
        )
        cmake = CMake(self)
        cmake.install()
        rmdir(self, os.path.join(self.package_folder, "lib", "cmake"))
        rmdir(self, os.path.join(self.package_folder, "lib", "pkgconfig"))

    def package_info(self):
        self.cpp_info.set_property("cmake_file_name", "Sluice")
        self.cpp_info.set_property("cmake_target_name", "Sluice::all")
        self.cpp_info.set_property("pkg_config_name", "sluice-all")

        self.cpp_info.components["sluice"].set_property("cmake_target_name", "Sluice::sluice")
        self.cpp_info.components["sluice"].set_property("pkg_config_name", "sluice")
        self.cpp_info.components["sluice"].libs = ["sluice"]
        if not self.options.shared:
            self.cpp_info.components["sluice"].defines = ["SLC_STATIC=1", "SLUICE_STATIC=1"]
            stdcpp = stdcpp_library(self)
            if stdcpp:
                self.cpp_info.components["sluice"].system_libs.append(stdcpp)
        if self.settings.os in ("Linux", "FreeBSD"):
            self.cpp_info.components["sluice"].system_libs.append("pthread")

        for comp, deps in (
            ("c", ["sluice"]),
            ("cxx", ["sluice"]),
            ("cxx_coro", ["cxx"]),
            ("execution", ["cxx"]),
        ):
            c = self.cpp_info.components[comp]
            c.set_property("cmake_target_name", f"Sluice::{comp}")
            c.requires = deps

        if self.options.with_asio:
            c = self.cpp_info.components["asio"]
            c.set_property("cmake_target_name", "Sluice::asio")
            c.requires = ["cxx", "asio::asio"]

        if self.options.with_telemetry:
            c = self.cpp_info.components["telemetry"]
            c.set_property("cmake_target_name", "Sluice::telemetry")
            c.set_property("pkg_config_name", "sluice-telemetry")
            c.libs = []
            c.bindirs = []
            c.libdirs = []
            c.requires = ["cxx"]

        if self.options.with_micro:
            c = self.cpp_info.components["micro"]
            c.set_property("cmake_target_name", "Sluice::micro")
            c.set_property("pkg_config_name", "sluice-micro")
            c.libs = ["sluice_micro"]
            if not self.options.shared:
                c.defines = ["SLUICE_MICRO_STATIC=1"]
            if self.settings.os == "Windows":
                c.system_libs.append("Synchronization")
            elif self.settings.os in ("Linux", "FreeBSD"):
                c.system_libs.append("pthread")
            c.requires = ["cxx"]

        if self.options.with_net:
            c = self.cpp_info.components["net"]
            c.set_property("cmake_target_name", "Sluice::net")
            c.set_property("pkg_config_name", "sluice-net")
            c.libs = ["sluice_net"]
            if not self.options.shared:
                c.defines = ["SLUICE_NET_STATIC=1"]
            if self.settings.os == "Windows":
                c.system_libs.extend(["ws2_32", "mswsock"])
            elif self.settings.os == "Linux":
                c.system_libs.append("pthread")
            c.requires = ["cxx_coro"]

        if self.options.with_coro_ext:
            c = self.cpp_info.components["coro_ext"]
            c.set_property("cmake_target_name", "Sluice::coro_ext")
            c.set_property("pkg_config_name", "sluice-coro-ext")
            c.libs = []
            c.bindirs = []
            c.libdirs = []
            c.requires = ["cxx_coro"]

        if self.options.with_control:
            c = self.cpp_info.components["control"]
            c.set_property("cmake_target_name", "Sluice::control")
            c.set_property("pkg_config_name", "sluice-control")
            c.libs = []
            c.bindirs = []
            c.libdirs = []
            c.requires = ["cxx"]

        if self.options.with_ipc:
            c = self.cpp_info.components["ipc"]
            c.set_property("cmake_target_name", "Sluice::ipc")
            c.set_property("pkg_config_name", "sluice-ipc")
            c.libs = ["sluice_ipc"]
            if not self.options.shared:
                c.defines = ["SLUICE_IPC_STATIC=1"]
            if self.settings.os in ("Linux", "FreeBSD"):
                c.system_libs.extend(["pthread", "rt"])
            c.requires = ["cxx"]
