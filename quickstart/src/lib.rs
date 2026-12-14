mod neutrino_proxy;

use blaze_ftc::JNI_OnLoad_handler;
use blaze_ftc::control::hardware::LynxHub;
use blaze_ftc::control::robot::Robot;
use blaze_ftc::crossbeam_channel::Receiver;
use blaze_ftc::jni::sys::jint;
use blaze_ftc::telemetry::telemetry::Telemetry;
use crate::neutrino_proxy::robot_init_neutrino;

#[unsafe(no_mangle)]
pub extern "C" fn JNI_OnLoad(_vm: *mut blaze_ftc::jni::sys::JavaVM, _: *mut std::ffi::c_void) -> jint {
    //called when java loads the library. the jni functions need initfunc once an opmode starts
    JNI_OnLoad_handler(initfunc)
}

///called by BlazeFTC.run(to_run). java/kotlin opmodes (DummyPlugOpMode, LogiCore) always pass 0
pub fn initfunc(hub_0: &'static LynxHub, hub_1: Option<&'static LynxHub>,
                gp_receiver: &'static Receiver<(Vec<u8>, Vec<u8>)>, telemetry: &'static Telemetry, to_run: i32) {
    log::info!("initfunc ran! to_run:{}", to_run);
    if to_run != 0 {
        log::error!("only opmode 0 (java bulk read/pinpoint callbacks) is built into this library, running that instead of {}", to_run);
    }
    Robot::new(hub_0, hub_1, gp_receiver, telemetry, robot_init_neutrino).init();
}
