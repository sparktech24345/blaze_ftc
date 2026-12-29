use std::cmp::PartialEq;
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI32, AtomicPtr, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use atomptr::AtomPtr;
use crossbeam_channel::{bounded, unbounded, Receiver, RecvTimeoutError, Sender, TrySendError};
use num_traits::real::Real;
use wait_on_address::AtomicWait;
use crate::control::hardware::Direction::{Backwards, Forwards};
use crate::sdk_proxy::proxy::Proxy;
use crate::serialization::command::Command::LynxCommand;
use crate::serialization::command_utils::Module;
use crate::serialization::lynx_commands::base_lynx_command::LynxCommand::{LynxGetBulkDataCommand, LynxGetBulkDataResponse, LynxSetMotorChannelEnableCommand, LynxSetMotorChannelModeCommand, LynxSetMotorPowerCommand, LynxSetServoConfigurationCommand, LynxSetServoEnableCommand, LynxSetServoPulseWidthCommand};
use crate::serialization::lynx_commands::base_lynx_command::LynxCommandData;
use crate::serialization::lynx_commands::lynx_commands::{DcMotorRunMode, DcMotorZeroPowerBehavior, LynxGetBulkDataCommandData, LynxGetBulkDataResponseData, LynxSetMotorChannelEnableCommandData, LynxSetMotorChannelModeCommandData, LynxSetMotorPowerCommandData, LynxSetServoConfigurationCommandData, LynxSetServoEnableCommandData, LynxSetServoPulseWidthCommandData};
use crate::telemetry::telemetry::get_allowed_to_send_dangerous_packets;
use crate::serialization::packet::{Packet, Packets};
use crate::{HUB_0, HUB_1};
use crate::opmode_gate::OPMODE_GATE;
use crate::sdk_proxy::send_proxy::register_packet;
use crate::sdk_proxy::send_proxy::register_packets;
use crate::serialization::command::Command;

///this should be on by default, it represents whether we do motor power caching or not.
/// it should only be turned off for debugging purposes, where you want to test worst-case timing
pub static DO_MOTOR_CACHING: AtomicBool = AtomicBool::new(true);
pub static MOTOR_CACHING_THRESHOLD: AtomicU32 = AtomicU32::new(50);
///stored in the motor power cache when we don't know what the hub is doing. it is far enough outside
/// the i16 range that no real power can be within MOTOR_CACHING_THRESHOLD of it, so the next write always goes out
const UNKNOWN_MOTOR_POWER: i32 = i32::MIN;
// Reassert active setpoints periodically in case a transient hub reset clears its output state.
const MOTOR_POWER_REFRESH_INTERVAL: Duration = Duration::from_millis(250);
static MOTOR_POWER_CLOCK_START: OnceLock<Instant> = OnceLock::new();

fn motor_power_clock_ns() -> u64 {
    MOTOR_POWER_CLOCK_START
        .get_or_init(Instant::now)
        .elapsed()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

fn should_skip_motor_power(
    old_power: i32,
    power: i16,
    caching_enabled: bool,
    threshold: u32,
    refresh_due: bool,
) -> bool {
    caching_enabled
        && !refresh_due
        && old_power.abs_diff(power as i32) <= threshold
        && !(power == 0 && old_power != 0)
}

///while a hub keeps flagging "attention required", how often we resend its outputs. the resend's own acks keep
///reporting the flag, so this also paces the retries until the hub accepts the outputs again
const ATTENTION_RESEND_INTERVAL: Duration = Duration::from_millis(100);

///a hub sets "attention required" on its acks when its status changed, e.g. a low battery put it in failsafe,
///which disables every motor channel and servo pwm. the SDK re-enables its outputs then, so blaze must too.
///resend on every change of the flag (going down = the hub just recovered) and periodically while it stays up
fn should_resend_for_attention(was: bool, attention: bool, since_last_resend: Duration) -> bool {
    match (was, attention) {
        (false, false) => false,
        (true, true) => since_last_resend >= ATTENTION_RESEND_INTERVAL,
        _ => true,
    }
}

///servo ports on a control/expansion hub
pub const SERVO_PORTS: usize = 6;
///pulse width range used for servo writes from java (0.0 -> MIN, 1.0 -> MAX). 500-2500us gives the full
///range of the team's 360 degree servos; the SDK default is 600-2400us
const SERVO_PULSE_MIN_US: f32 = 500.0;
const SERVO_PULSE_MAX_US: f32 = 2500.0;
///pwm frame period for every servo: the SDK default (PwmControl.PwmRange.usFrameDefault). the team's
///setPwmRange calls only change the pulse range, never the frame
const SERVO_FRAME_PERIOD_US: u16 = 20000;

///maps a servo position (clamped to 0.0..=1.0) to a pulse width in microseconds
fn servo_pulse_width(position: f64) -> u16 {
    ((position as f32).clamp(0.0, 1.0) * (SERVO_PULSE_MAX_US - SERVO_PULSE_MIN_US) + SERVO_PULSE_MIN_US) as u16
}

type Data = LynxGetBulkDataResponseData;
#[derive(Debug)]
pub struct LynxHub {
    pub module: Module,
    last_motor_powers: [AtomicI32; 4],
    last_motor_power_sent_ns: [AtomicU64; 4],
    ///whether we already sent the pwm enable for each servo port since the last opmode start/stop
    servo_enabled: [AtomicBool; SERVO_PORTS],
    ///last position sent to each servo this opmode (NaN = none). java only writes a servo when its position
    ///changes, so after a lost write we resend these ourselves
    last_servo_positions: Mutex<[f64; SERVO_PORTS]>,
    ///set when a write to this hub was lost; the robot loop's tick then resends the servo positions
    servo_resend_needed: AtomicBool,
    ///like servo_resend_needed, for the motor channel enables and powers
    motor_resend_needed: AtomicBool,
    ///"attention required" from the hub's last ack, see should_resend_for_attention
    attention_required: AtomicBool,
    last_attention_resend_ns: AtomicU64,
    ///true = forward
    motor_directions: [AtomicBool; 4],
    motor_zero_power_behaviors: [AtomicU8; 4],
    motor_modes: [AtomicU8; 4],
    pub(crate) is_over_rs: Option<(Sender<()>, Receiver<()>)>,
    pub sender: Sender<Packets>,
    pub sdk_proxy: UnderlyingHw,
    pub receiver: Receiver<Packet>,
    last_packet: AtomPtr<(Packet, Instant)>,
    last_packet_rec: AtomPtr<(Packet, Instant)>,
    last_lockout_reset: AtomPtr<Instant>,
}
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Direction {
    Forwards,
    Backwards
}
#[derive(Debug)]
pub enum UnderlyingHw {
    DirectProxy(Proxy),
    OtherHub(&'static LynxHub)
}
impl Direction {
    fn mult(&self) -> f32 {
        match self {
            Forwards => {1.0}
            Backwards => {-1.0}
        }
    }
}

impl LynxHub {
    pub fn new(module: Module, out: Sender<Packets>, sdk_proxy: UnderlyingHw, receiver: Receiver<Packet>, is_over_rs: bool) -> LynxHub {
        let bd = bounded(1);
        bd.0.send(()).unwrap();
        LynxHub {
            module,
            last_motor_powers: [const { AtomicI32::new(UNKNOWN_MOTOR_POWER) }; 4],
            last_motor_power_sent_ns: [const { AtomicU64::new(0) }; 4],
            servo_enabled: [const { AtomicBool::new(false) }; SERVO_PORTS],
            last_servo_positions: Mutex::new([f64::NAN; SERVO_PORTS]),
            servo_resend_needed: AtomicBool::new(false),
            motor_resend_needed: AtomicBool::new(false),
            attention_required: AtomicBool::new(false),
            last_attention_resend_ns: AtomicU64::new(0),
            motor_directions: [AtomicBool::new(true), AtomicBool::new(true), AtomicBool::new(true), AtomicBool::new(true)],
            sender: out,
            sdk_proxy,
            receiver,
            motor_zero_power_behaviors: [AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0)],
            motor_modes: [AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0)],
            is_over_rs: match is_over_rs {
                true => {Some(bd)}
                false => {None}
            },
            last_packet: AtomPtr::new((Packet::null(), Instant::now())),
            last_packet_rec: AtomPtr::new((Packet::null(), Instant::now())),
            last_lockout_reset: AtomPtr::new(Instant::now()),
        }
    }
    pub fn get_motor_direction(&self, motor: usize) -> Direction {
        if self.motor_directions[motor].load(Ordering::SeqCst) {
            Forwards
        } else {Backwards}
    }
    pub fn should_consume(&self, data: &Packet) -> Option<Data> {
        if data.src_module_addr == self.module.module_addr {
            match &data.payload_data {
                LynxCommand(it) => {
                    match it.command {
                        LynxGetBulkDataResponse(mut it) => {
                            for i in 0..self.motor_directions.len() {
                                if self.get_motor_direction(i) == Backwards {
                                    it.motors[i].position *= -1;
                                    it.motors[i].velocity *= -1;
                                }
                            }
                            Some(it)
                        }
                        _ => None
                    }
                }
                _ => { None }
            }
        } else { None }
    }
    pub fn notify_receive_packet(&'static self, pack: &Packet) {
        if let Command::Ack(ack) = &pack.payload_data {
            self.note_attention(ack.attention_required);
        }
        if let Some(w) = &self.is_over_rs {
            let token_already_full = match w.0.try_send(()) {
                Ok(()) => false,
                Err(TrySendError::Full(())) => {
                    log::info!("already have data in rs485 unblocker!");
                    true
                }
                Err(TrySendError::Disconnected(())) => {
                    panic!("could not send rs485 unblocker: disconnected");
                }
            };
            log::trace!("RS485 received packet; token_already_full={}", token_already_full);
            self.last_packet_rec.swap((pack.clone(), Instant::now()));
        }
    }
    pub fn notify_send_packet(&'static self, pck: &Packet) {
        if let Some(w) = &self.is_over_rs {
            log::trace!("maybe going to wait on rs485, nm:{}, data:{}", pck.message_number, pck.payload_data);
            let wait_started = Instant::now();
            loop {
                let wait_result = w.1.recv_timeout(Duration::from_millis(25));
                match wait_result {
                    Ok(_) => break,
                    Err(it) => {
                        let last_reset = self.last_lockout_reset.swap(Instant::now());
                        let last = self.last_packet.get_ref();
                        let last_rec = self.last_packet_rec.get_ref();
                        log::info!("Error trying to send on RS485! {}, us: {}, last packet: {}, elapsed: {} ms, last packet rec: {}, elapsed: {}", it, pck, last.0, last.1.elapsed().as_millis(), last_rec.0, last_rec.1.elapsed().as_millis());
                        if last_reset.elapsed().as_millis() > 25
                            || wait_started.elapsed() >= Duration::from_millis(50)
                        {
                            log::info!("just continuing despite lockout! check:{}", pck.checksum);
                            //Just continue. The packet will be written to the line.
                            break;
                        } else {
                            log::info!("last reset recent. retrying RS485 send wait. check:{}", pck.checksum);
                        }
                    }
                }
            }
            log::trace!("done waiting on rs485, nm:{}", pck.message_number);
            self.last_packet.swap((pck.clone(), Instant::now()));
        }
    }
    fn prepare_send_packet(&'static self, mut packet: Packet) -> (Packet, u8) {
        let proxy = self.get_proxy();
        let num = register_packet(&proxy.message_list);
        proxy.forget_transforms(&[num]);
        packet.message_number = num;
        packet.reference_number = num;
        packet.checksum = packet.checksum();
        (packet, num)
    }
    pub fn send_prepared_packet(&'static self, packet: Packet) -> bool {
        log::trace!("waiting for packet: d:{} --- {}", packet.dest_module_addr, packet);
        self.notify_send_packet(&packet);
        log::trace!("done waiting for packet: {:?}", packet.dest_module_addr);
        if self.sender.send(packet.into()).is_err() {
            self.handle_output_disconnect();
            false
        } else {
            true
        }
    }
    pub fn send_packet(&'static self, packet: Packet) -> Option<u8> {
        let (packet, num) = self.prepare_send_packet(packet);
        self.send_prepared_packet(packet).then_some(num)
    }

    fn prepare_send_packets(&'static self, packets: &mut Packets) {
        let proxy = self.get_proxy();
        let num = register_packets(&proxy.message_list, packets.len() as u8);
        proxy.forget_transforms(&num);
        for i in 0..packets.len() {
            packets[i].message_number = num[i];
            packets[i].reference_number = num[i];
            packets[i].checksum = packets[i].checksum();
        }
    }
    pub fn send_packets(&'static self, mut packets: Packets) -> Option<()> {
        if self.is_over_rs.is_some() {
            return None
        }
        self.prepare_send_packets(&mut packets);
        if self.sender.send(packets).is_err() {
            self.handle_output_disconnect();
            None
        } else {
            Some(())
        }
    }
    pub fn get_proxy(&'static self) -> &'static Proxy {
        match &self.sdk_proxy {
            UnderlyingHw::DirectProxy(it) => it,
            UnderlyingHw::OtherHub(it) => it.get_proxy()
        }
    }
    ///Construct and send a Lynx command, returning its message number if it was queued successfully.
    ///sends nothing while no opmode is active (see OPMODE_GATE)
    pub fn send_lynx_packet(&'static self, lynx_command: crate::serialization::lynx_commands::base_lynx_command::LynxCommand) -> Option<u8> {
        if !OPMODE_GATE.allows(&lynx_command) {
            return None;
        }
        let resp = LynxCommand(LynxCommandData { module: &self.module, command: lynx_command });
        let packet = Packet::new_full(resp, self.module.module_addr, 0, 0, 0);
        log::trace!("lynx writing packet {}", packet);
        self.send_packet(packet)
    }
    ///then call hub.send_prepared_packet(packet);
    pub fn prepare_send_lynx_packet(&'static self, lynx_command: crate::serialization::lynx_commands::base_lynx_command::LynxCommand) -> (Packet, u8) {
        let resp = LynxCommand(LynxCommandData { module: &self.module, command: lynx_command });
        let packet = Packet::new_full(resp, self.module.module_addr, 0, 0, 0);
        log::trace!("lynx writing packet {}", packet);
        self.prepare_send_packet(packet)
    }
    fn handle_output_disconnect(&'static self) {
        log::error!("hardware output channel disconnected for hub {}; stopping robot", self.module.module_addr);
        self.invalidate_motor_cache();
        crate::link_failure(self.get_proxy().link_id());
    }
    pub fn send_lynx_packets(&'static self, lynx_command: Vec<crate::serialization::lynx_commands::base_lynx_command::LynxCommand>) -> Option<()> {
        let packets: Vec<Packet> = lynx_command.into_iter().map(|it| {
            let resp = LynxCommand(LynxCommandData { module: &self.module, command: it });
            Packet::new_full(resp, self.module.module_addr, 0, 0, 0)
        }).collect();
        log::trace!("lynx writing packets {}", packets.len());
        self.send_packets(packets)
    }
    pub fn send_motor_command(&'static self, motor: u8, mut power: f32) {
        if motor as usize >= self.last_motor_powers.len() {
            log::error!("cannot set power of motor {}: hubs only have {} motor ports", motor, self.last_motor_powers.len());
            return;
        }
        power = self.get_motor_direction(motor as usize).mult() * power;
        if power.abs() > 1.0 {
            log::trace!("attempted to fire motor w/ power > 1");
            power = if power > 1.0 {1.0} else {-1.0};
        }
        let calculated = (power * (i16::MAX as f32)) as i16;
        let _ = self.send_motor_command_i16(motor, calculated);
    }
    pub fn send_motor_command_i16(&'static self, motor: u8, power: i16) -> Option<()> {
        if motor as usize >= self.last_motor_powers.len() {
            log::error!("cannot set power of motor {}: hubs only have {} motor ports", motor, self.last_motor_powers.len());
            return None;
        }
        let motor_index = motor as usize;
        let old_power = self.last_motor_powers[motor_index].load(Ordering::SeqCst);
        let now_ns = motor_power_clock_ns();
        let last_sent_ns = self.last_motor_power_sent_ns[motor_index].load(Ordering::SeqCst);
        let refresh_due = last_sent_ns == 0
            || now_ns.saturating_sub(last_sent_ns) >= MOTOR_POWER_REFRESH_INTERVAL.as_nanos() as u64;
        if should_skip_motor_power(
            old_power,
            power,
            DO_MOTOR_CACHING.load(Ordering::SeqCst),
            MOTOR_CACHING_THRESHOLD.load(Ordering::SeqCst),
            refresh_due,
        ) {
            return Some(());
        }
        let lynx_command = LynxSetMotorPowerCommand(LynxSetMotorPowerCommandData { motor, power});
        if self.send_lynx_packet(lynx_command).is_some() {
            self.last_motor_powers[motor_index].store(power as i32, Ordering::SeqCst);
            self.last_motor_power_sent_ns[motor_index].store(now_ns, Ordering::SeqCst);
            Some(())
        } else {
            self.last_motor_powers[motor_index].store(UNKNOWN_MOTOR_POWER, Ordering::SeqCst);
            self.last_motor_power_sent_ns[motor_index].store(0, Ordering::SeqCst);
            None
        }
        //let packet = Packet::new(lynx_command.to_command(&self.module), self.module.module_addr, 0);
        //self.send_packet(packet);
    }
    pub fn send_motor_commands(&'static self, mut power: [f64; 4]) -> Option<()> {
        let mut out_power = [None; 4];
        for i in 0..4 {
            if power[i].is_finite() {
                power[i] = self.get_motor_direction(i).mult() as f64 * power[i].clamp(-1.0, 1.0);
                out_power[i] = Some((power[i] * (i16::MAX as f64)) as i16);
            }
        }
        self.send_motor_commands_i16(&out_power)
    }
    pub fn send_motor_commands_i16(&'static self, power: &[Option<i16>]) -> Option<()> {
        let mut sent_motor_powers = Vec::new();
        let packets: Vec<crate::serialization::lynx_commands::base_lynx_command::LynxCommand> = power.into_iter().take(self.last_motor_powers.len()).enumerate().filter_map(|(i, power)| {
            let power = if let Some(it) = power {*it} else {
                return None;
            };
            if !OPMODE_GATE.allows_motor_power(power) {
                return None;
            }
            let last_power = self.last_motor_powers[i].load(Ordering::SeqCst);
            let now_ns = motor_power_clock_ns();
            let last_sent_ns = self.last_motor_power_sent_ns[i].load(Ordering::SeqCst);
            let refresh_due = last_sent_ns == 0
                || now_ns.saturating_sub(last_sent_ns) >= MOTOR_POWER_REFRESH_INTERVAL.as_nanos() as u64;
            if should_skip_motor_power(
                last_power,
                power,
                DO_MOTOR_CACHING.load(Ordering::SeqCst),
                MOTOR_CACHING_THRESHOLD.load(Ordering::SeqCst),
                refresh_due,
            ) {
                return None;
            }
            sent_motor_powers.push((i, power));
            Some(LynxSetMotorPowerCommand(LynxSetMotorPowerCommandData { motor: i as u8, power }))
        }).collect();
        if packets.len() == 0 {
            return Some(())
        }
        if self.is_over_rs.is_some() {
            //send_packets refuses batches over RS485, so send each command separately.
            for (packet, (motor, power)) in packets.into_iter().zip(sent_motor_powers) {
                if self.send_lynx_packet(packet).is_none() {
                    self.invalidate_motor_cache();
                    return None;
                }
                self.last_motor_powers[motor].store(power as i32, Ordering::SeqCst);
                self.last_motor_power_sent_ns[motor].store(motor_power_clock_ns(), Ordering::SeqCst);
            }
            return Some(());
        }
        if self.send_lynx_packets(packets).is_some() {
            let now_ns = motor_power_clock_ns();
            for (motor, power) in sent_motor_powers {
                self.last_motor_powers[motor].store(power as i32, Ordering::SeqCst);
                self.last_motor_power_sent_ns[motor].store(now_ns, Ordering::SeqCst);
            }
            Some(())
        } else {
            self.invalidate_motor_cache();
            None
        }
    }
    ///forget the cached motor powers so the next write to every motor is actually sent.
    ///call this whenever something other than us may have changed the motor powers (e.g. the SDK stopping an opmode)
    pub fn invalidate_motor_cache(&self) {
        for power in &self.last_motor_powers {
            power.store(UNKNOWN_MOTOR_POWER, Ordering::SeqCst);
        }
        for sent_at in &self.last_motor_power_sent_ns {
            sent_at.store(0, Ordering::SeqCst);
        }
        self.motor_resend_needed.store(false, Ordering::SeqCst);
    }
    ///the SDK disables servo pwm when an opmode stops, so the enable has to be sent again afterwards
    ///called when an opmode starts or stops: forget everything, including what to resend (resending after a stop
    ///would undo the SDK disabling the servos)
    pub fn invalidate_servo_state(&self) {
        for enabled in &self.servo_enabled {
            enabled.store(false, Ordering::SeqCst);
        }
        self.servo_resend_needed.store(false, Ordering::SeqCst);
        *self.last_servo_positions.lock().unwrap_or_else(|it| it.into_inner()) = [f64::NAN; SERVO_PORTS];
    }
    ///the hub may have dropped our outputs (a lost usb write, or a failsafe after a low battery): resend motor
    ///channel enables, motor powers, servo enables and servo positions on the robot loop's next tick
    pub fn mark_outputs_lost(&self) {
        self.motor_resend_needed.store(true, Ordering::SeqCst);
        for enabled in &self.servo_enabled {
            enabled.store(false, Ordering::SeqCst);
        }
        self.servo_resend_needed.store(true, Ordering::SeqCst);
    }
    fn note_attention(&self, attention: bool) {
        let was = self.attention_required.swap(attention, Ordering::SeqCst);
        let now_ns = motor_power_clock_ns();
        let since_last = Duration::from_nanos(now_ns.saturating_sub(self.last_attention_resend_ns.load(Ordering::SeqCst)));
        if !should_resend_for_attention(was, attention, since_last) {
            return;
        }
        if was != attention {
            log::info!("hub {} attention required: {} -> {}, resending outputs", self.module.module_addr, was, attention);
        }
        self.last_attention_resend_ns.store(now_ns, Ordering::SeqCst);
        self.mark_outputs_lost();
    }
    ///called from the robot loop's tick. resends what mark_outputs_lost asked for
    pub fn resend_outputs_if_needed(&'static self) {
        //after close() the SDK owns the outputs: never re-enable motors it just stopped
        if !OPMODE_GATE.is_open() || !get_allowed_to_send_dangerous_packets() {
            return;
        }
        if self.motor_resend_needed.swap(false, Ordering::SeqCst) {
            let mut commands = vec![];
            for (motor, power) in self.last_motor_powers.iter().enumerate() {
                let power = power.load(Ordering::SeqCst);
                if power == UNKNOWN_MOTOR_POWER {
                    continue;//never driven by blaze this opmode, leave it to the SDK
                }
                let motor = motor as u8;
                //same order as the SDK: power first, then enable
                commands.push(LynxSetMotorPowerCommand(LynxSetMotorPowerCommandData { motor, power: power as i16 }));
                commands.push(LynxSetMotorChannelEnableCommand(LynxSetMotorChannelEnableCommandData { motor, enabled: true }));
            }
            if !commands.is_empty() {
                let _ = self.send_lynx_commands(commands);
            }
        }
        if self.servo_resend_needed.swap(false, Ordering::SeqCst) {
            let positions = *self.last_servo_positions.lock().unwrap_or_else(|it| it.into_inner());
            if positions.iter().any(|it| it.is_finite()) {
                let _ = self.send_servo_commands(positions);
            }
        }
    }
    ///sends the commands as one batch, or one by one over RS485 (send_packets refuses batches there)
    fn send_lynx_commands(&'static self, commands: Vec<crate::serialization::lynx_commands::base_lynx_command::LynxCommand>) -> Option<()> {
        //all or nothing: a batch is one unit (e.g. a servo's position and enable)
        if !commands.iter().all(|it| OPMODE_GATE.allows(it)) {
            return None;
        }
        if self.is_over_rs.is_some() {
            for command in commands {
                self.send_lynx_packet(command)?;
            }
            Some(())
        } else {
            self.send_lynx_packets(commands)
        }
    }
    ///positions are 0.0..=1.0, NaN leaves that servo alone
    pub fn send_servo_commands(&'static self, positions: [f64; SERVO_PORTS]) -> Option<()> {
        let mut commands = Vec::with_capacity(SERVO_PORTS * 3);
        let mut newly_enabled = Vec::new();
        for (servo, position) in positions.iter().enumerate() {
            if !position.is_finite() {
                continue;
            }
            let servo = servo as u8;
            let enabling = !self.servo_enabled[servo as usize].load(Ordering::SeqCst);
            if enabling {
                //a hub that lost power forgets the frame period the SDK configured at init, and then its
                //servos stay dead even when enabled. resend it whenever we (re)enable a servo
                commands.push(LynxSetServoConfigurationCommand(LynxSetServoConfigurationCommandData {
                    servo,
                    frame_period: SERVO_FRAME_PERIOD_US,
                }));
            }
            //same order as the SDK: position first, then enable, so the servo never jumps to an old position
            commands.push(LynxSetServoPulseWidthCommand(LynxSetServoPulseWidthCommandData {
                servo,
                pulse_width: servo_pulse_width(*position),
            }));
            if enabling {
                commands.push(LynxSetServoEnableCommand(LynxSetServoEnableCommandData { servo, enabled: true }));
                newly_enabled.push(servo as usize);
            }
        }
        if commands.is_empty() {
            return Some(());
        }
        self.send_lynx_commands(commands)?;
        for servo in newly_enabled {
            self.servo_enabled[servo].store(true, Ordering::SeqCst);
        }
        let mut last = self.last_servo_positions.lock().unwrap_or_else(|it| it.into_inner());
        for (old, new) in last.iter_mut().zip(positions) {
            if new.is_finite() {
                *old = new;
            }
        }
        Some(())
    }
    pub fn send_servo_command(&'static self, servo: u8, position: f32) {
        if servo as usize >= SERVO_PORTS || !position.is_finite() {
            log::error!("cannot set servo {} to position {}", servo, position);
            return;
        }
        let mut positions = [f64::NAN; SERVO_PORTS];
        positions[servo as usize] = position as f64;
        let _ = self.send_servo_commands(positions);
    }
    ///returns the request's message number; the response carries it as its reference number
    pub fn send_bulk_read(&'static self) -> Option<u8> {
        self.send_lynx_packet(LynxGetBulkDataCommand(LynxGetBulkDataCommandData {}))
    }
    pub fn set_direction(&self, motor: u8, direction: Direction) {
        self.motor_directions[motor as usize].store(direction == Forwards, Ordering::SeqCst);
    }

    pub fn set_zero_power_behavior(&'static self, motor: u8, zpb: DcMotorZeroPowerBehavior) {
        self.set_behavior(motor, self.get_motor_mode(motor), zpb);
    }
    pub fn set_motor_mode(&'static self, motor: u8, mode: DcMotorRunMode) {
        self.set_behavior(motor, mode, self.get_zero_power_behavior(motor));
    }
    pub fn set_behavior(&'static self, motor: u8, run_mode: DcMotorRunMode, zero_power_behavior: DcMotorZeroPowerBehavior) {
        let lynx_command = LynxSetMotorChannelModeCommand(LynxSetMotorChannelModeCommandData {
            motor,
            run_mode,
            zero_power_behavior,
        });
        self.send_lynx_packet(lynx_command);

        self.set_motor_mode_inner_(motor, run_mode);
        self.set_zero_power_behavior_inner_(motor, zero_power_behavior);
    }
    ///Returns whether the packet was actually sent
    pub(crate) fn send_from_sdk(&'static self, packet: Packet, from_another_proxy: Option<&'static LynxHub>) -> bool {
        //this function sends on data we just got from the sdk. it's here because the ex hub may not
        //have the same underlying serial port as the ctrl hub, so we determine which one to look at
        //and call it.
        match &self.sdk_proxy {
            UnderlyingHw::DirectProxy(sdk_proxy) => {
                sdk_proxy.write(packet, from_another_proxy)
            }
            UnderlyingHw::OtherHub(it) => {
                if !it.send_from_sdk(packet, if self.is_over_rs.is_some() {Some(self)} else {None}) {
                    //self.notify_receive_packet(); //TODO
                }
                true
            }
        }
    }
    pub(crate) fn read_for_sdk(&self, len: i32) -> Vec<u8> {
        match &self.sdk_proxy {
            UnderlyingHw::DirectProxy(it) => {it.read(len as usize)}
            UnderlyingHw::OtherHub(it) => {it.read_for_sdk(len)}
        }
    }
    pub fn get_for_id(id: u8) -> &'static LynxHub {
        Self::get_for_id_careful(id).expect("get_for_id_careful found no hub 0!")
    }
    pub fn ctrl_hub_inited() -> bool {
        HUB_0.get().is_some()
    }
    pub fn get_for_id_careful(id: u8) -> Option<&'static LynxHub> {
        if let Some(hub) = HUB_1.get() {
            if hub.module.module_addr == id {
                Some(hub)
            } else {
                Some(HUB_0.get().expect("no hub 0!"))
            }
        } else {
            HUB_0.get()
        }
    }

    pub fn get_zero_power_behavior(&self, motor: u8) -> DcMotorZeroPowerBehavior {
        let num = self.motor_zero_power_behaviors[motor as usize].load(Ordering::SeqCst);
        DcMotorZeroPowerBehavior::try_from(num).expect("invalid zero power behavior")
    }
    pub fn get_motor_mode(&self, motor: u8) -> DcMotorRunMode {
        let num = self.motor_modes[motor as usize].load(Ordering::SeqCst);
        DcMotorRunMode::try_from(num).expect("invalid motor run mode")
    }
    pub fn set_zero_power_behavior_inner_(&self, motor: u8, zpb: DcMotorZeroPowerBehavior) {
        self.motor_zero_power_behaviors[motor as usize].store(zpb as u8, Ordering::SeqCst);
    }
    pub fn set_motor_mode_inner_(&self, motor: u8, mm: DcMotorRunMode) {
        self.motor_modes[motor as usize].store(mm as u8, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod motor_cache_tests {
    use super::*;

    #[test]
    fn servo_positions_map_to_the_full_pulse_range() {
        assert_eq!(servo_pulse_width(0.0), 500);
        assert_eq!(servo_pulse_width(0.5), 1500);
        assert_eq!(servo_pulse_width(1.0), 2500);
        //out of range positions are clamped instead of wrapping into a nonsense pulse
        assert_eq!(servo_pulse_width(-3.0), 500);
        assert_eq!(servo_pulse_width(7.0), 2500);
    }

    #[test]
    fn outputs_are_resent_when_the_hub_asks_for_attention() {
        let soon = Duration::from_millis(5);
        assert!(!should_resend_for_attention(false, false, soon), "nothing happened");
        assert!(should_resend_for_attention(false, true, soon), "hub just flagged a status change (e.g. failsafe)");
        assert!(should_resend_for_attention(true, false, soon), "hub just recovered: outputs must come back now");
        assert!(!should_resend_for_attention(true, true, soon), "still flagged, resent moments ago");
        assert!(should_resend_for_attention(true, true, ATTENTION_RESEND_INTERVAL), "still flagged: retry");
    }

    #[test]
    fn unchanged_motor_power_is_refreshed_after_interval() {
        assert!(should_skip_motor_power(12000, 12000, true, 50, false));
        assert!(!should_skip_motor_power(12000, 12000, true, 50, true));
    }

    #[test]
    fn motor_cache_preserves_deadband_and_zero_power_behavior() {
        assert!(should_skip_motor_power(12000, 12020, true, 50, false));
        assert!(!should_skip_motor_power(12000, 0, true, 50, false));
        assert!(!should_skip_motor_power(12000, 12000, false, 50, false));
    }
}