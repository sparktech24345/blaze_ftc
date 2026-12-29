use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use crate::serialization::lynx_commands::base_lynx_command::LynxCommand;

///open while an opmode is active (from its init until BlazeFTC.close). while closed, blaze sends nothing to the
///hubs on its own: only the SDK's packets pass through. the hardware threads must keep running either way, because
///the SDK's own hub connection goes through them for as long as the app lives
pub(crate) static OPMODE_GATE: OpModeGate = OpModeGate::new();

pub(crate) struct OpModeGate {
    open: AtomicBool,
    ///whether we already logged a blocked command since the gate last closed
    reported: AtomicBool,
    lock: Mutex<()>,
    opened: Condvar,
}
impl OpModeGate {
    pub(crate) const fn new() -> Self {
        Self { open: AtomicBool::new(false), reported: AtomicBool::new(false), lock: Mutex::new(()), opened: Condvar::new() }
    }
    pub(crate) fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }
    pub(crate) fn open(&self) {
        if self.open.swap(true, Ordering::SeqCst) {
            return;
        }
        //taking the lock means a waiter is either before its check (and sees true) or already waiting (and is woken)
        drop(self.lock.lock().unwrap_or_else(|it| it.into_inner()));
        self.opened.notify_all();
        log::info!("opmode active: blaze may use the hubs");
    }
    pub(crate) fn close(&self) {
        self.reported.store(false, Ordering::SeqCst);
        if self.open.swap(false, Ordering::SeqCst) {
            log::info!("no opmode active: blaze is idle, only passing on the SDK's packets");
        }
    }
    ///sleeps (no polling) until an opmode is active
    pub(crate) fn wait_until_open(&self) {
        let mut guard = self.lock.lock().unwrap_or_else(|it| it.into_inner());
        while !self.is_open() {
            guard = self.opened.wait(guard).unwrap_or_else(|it| it.into_inner());
        }
    }
    ///whether blaze may send this command now. stopping a motor is always allowed
    pub(crate) fn allows(&self, command: &LynxCommand) -> bool {
        if self.is_open() || matches!(command, LynxCommand::LynxSetMotorPowerCommand(it) if it.power == 0) {
            return true;
        }
        self.report_blocked();
        false
    }
    pub(crate) fn allows_motor_power(&self, power: i16) -> bool {
        if power == 0 || self.is_open() {
            return true;
        }
        self.report_blocked();
        false
    }
    ///once per idle period: a leftover thread may try hundreds of times a second
    fn report_blocked(&self) {
        if !self.reported.swap(true, Ordering::SeqCst) {
            log::warn!("blocked a blaze command: no opmode is active (further ones are not logged)");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::MutexGuard;
    use std::time::Duration;
    use crossbeam_channel::{unbounded, Receiver, Sender};
    use crate::control::hardware::{LynxHub, UnderlyingHw};
    use crate::sdk_proxy::proxy::Proxy;
    use crate::serialization::command::Command;
    use crate::serialization::command_utils::Module;
    use crate::serialization::commands::{AckData, QueryInterfaceData};
    use crate::serialization::packet::{Packet, Packets};

    ///the hubs use the one global gate, so tests that touch it must not overlap
    static GLOBAL_GATE: Mutex<()> = Mutex::new(());
    static RUNNING: AtomicBool = AtomicBool::new(true);
    const TIMEOUT: Duration = Duration::from_secs(2);
    const QUIET: Duration = Duration::from_millis(100);

    ///a hub whose "wire" is a pair of channels
    fn hub() -> (&'static LynxHub, Receiver<Packets>, Sender<Packet>, MutexGuard<'static, ()>) {
        let guard = GLOBAL_GATE.lock().unwrap_or_else(|it| it.into_inner());
        OPMODE_GATE.close();
        let (to_wire, wire) = unbounded();
        let (from_wire, replies) = unbounded();
        let (tx, rx, proxy) = Proxy::new(to_wire, replies, &RUNNING, 1);
        let module = Module { module_addr: 173, ..Module::null() };
        let hub = Box::leak(Box::new(LynxHub::new(module, tx, UnderlyingHw::DirectProxy(proxy), rx, false)));
        (hub, wire, from_wire, guard)
    }
    fn powers(packets: &Packets) -> Vec<(u8, i16)> {
        packets.iter().filter_map(|it| match &it.payload_data {
            Command::LynxCommand(it) => match &it.command {
                LynxCommand::LynxSetMotorPowerCommand(it) => Some((it.motor, it.power)),
                _ => None,
            },
            _ => None,
        }).collect()
    }

    #[test]
    fn idle_blaze_sends_no_commands_of_its_own() {
        let (hub, wire, _replies, _guard) = hub();
        hub.send_motor_command(0, 0.5);
        hub.send_motor_commands([0.5, -0.5, 1.0, f64::NAN]);
        hub.send_servo_commands([0.5; 6]);
        hub.send_servo_command(1, 0.5);
        assert_eq!(hub.send_bulk_read(), None);
        assert!(wire.recv_timeout(QUIET).is_err());
    }
    #[test]
    fn motors_can_be_stopped_while_idle() {
        let (hub, wire, _replies, _guard) = hub();
        hub.send_motor_command(2, 0.0);
        assert_eq!(powers(&wire.recv_timeout(TIMEOUT).unwrap()), vec![(2, 0)]);
        //a mixed batch still stops the motors it wants stopped
        hub.invalidate_motor_cache();//otherwise motor 2's repeated 0 is skipped as unchanged
        hub.send_motor_commands([0.0, 0.7, 0.0, f64::NAN]);
        assert_eq!(powers(&wire.recv_timeout(TIMEOUT).unwrap()), vec![(0, 0), (2, 0)]);
    }
    #[test]
    fn everything_is_sent_while_an_opmode_is_active() {
        let (hub, wire, _replies, _guard) = hub();
        hub.send_motor_command(0, 1.0);//blocked, and must not be remembered as sent
        OPMODE_GATE.open();
        hub.send_motor_command(0, 1.0);
        assert_eq!(powers(&wire.recv_timeout(TIMEOUT).unwrap()), vec![(0, i16::MAX)]);
        hub.send_servo_commands([0.5; 6]);
        assert_eq!(wire.recv_timeout(TIMEOUT).unwrap().len(), 18);//frame period + position + enable for 6 servos
        assert!(hub.send_bulk_read().is_some());
        assert_eq!(wire.recv_timeout(TIMEOUT).unwrap().len(), 1);
        OPMODE_GATE.close();
        hub.send_motor_command(0, 0.5);
        assert!(wire.recv_timeout(QUIET).is_err());
    }
    #[test]
    fn outputs_are_not_restored_after_a_failsafe_while_idle() {
        let (hub, wire, _replies, _guard) = hub();
        crate::telemetry::telemetry::set_allowed_to_send_dangerous_packets(true);
        OPMODE_GATE.open();
        hub.send_motor_command(0, 1.0);
        wire.recv_timeout(TIMEOUT).unwrap();
        hub.mark_outputs_lost();
        hub.resend_outputs_if_needed();
        assert_eq!(powers(&wire.recv_timeout(TIMEOUT).unwrap()), vec![(0, i16::MAX)]);
        hub.mark_outputs_lost();
        OPMODE_GATE.close();
        hub.resend_outputs_if_needed();
        assert!(wire.recv_timeout(QUIET).is_err());
    }
    #[test]
    fn sdk_packets_and_replies_pass_while_idle() {
        let (hub, wire, replies, _guard) = hub();
        for i in 1..=20u8 {
            let command = Command::QueryInterface(QueryInterfaceData::new_deka());
            assert!(hub.send_from_sdk(Packet::new(command, 173, i), None));
            let sent = wire.recv_timeout(TIMEOUT).unwrap().remove(0);
            let ack = Command::Ack(AckData { attention_required: i % 2 == 0 });
            replies.send(Packet::new_full(ack, 0, 173, sent.message_number, sent.message_number)).unwrap();
            //the very first read drops the 4 header bytes, see Proxy::read
            assert!(!hub.read_for_sdk(64).is_empty());
        }
    }
    #[test]
    fn waiting_thread_wakes_when_an_opmode_starts() {
        static GATE: OpModeGate = OpModeGate::new();
        let (tx, rx) = unbounded();
        std::thread::spawn(move || { GATE.wait_until_open(); tx.send(()).unwrap(); });
        assert!(rx.recv_timeout(QUIET).is_err());
        GATE.open();
        rx.recv_timeout(TIMEOUT).expect("the waiting thread did not wake up");
        GATE.wait_until_open();//already open: returns immediately
    }
}
