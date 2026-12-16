#include "tools/cabana/streams/logseries.h"

#include <cstdlib>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <string_view>
#include <utility>

#include <kj/exception.h>

#include "tools/cabana/utils/strings.h"

namespace log_extract {

namespace dbc { class Database; }

enum class CanServiceKind : uint8_t { Can, Sendcan };

struct RouteSeries {
  std::string path;
  std::vector<double> times;
  std::vector<double> values;
};

struct EnumInfo {
  std::vector<std::string> names;
  bool is_text = false;
  std::unordered_map<std::string, size_t> text_indices;

  double text_value(std::string text) {
    is_text = true;
    auto [it, inserted] = text_indices.try_emplace(text, names.size());
    if (inserted) names.push_back(std::move(text));
    return static_cast<double>(it->second);
  }
};

constexpr size_t INVALID_SLOT = std::numeric_limits<size_t>::max();

struct SeriesAccumulator {
  std::vector<RouteSeries> fixed_series;
  std::vector<RouteSeries> dynamic_series;
  std::unordered_map<std::string, size_t> dynamic_slots;
  std::unordered_map<std::string, std::vector<size_t>> list_scalar_slots;
  std::unordered_map<std::string, EnumInfo> enum_info;
};

__attribute__((noinline)) void append_fixed_scalar_point(RouteSeries *series, double tm, double value) {
  series->times.push_back(tm);
  series->values.push_back(value);
}

size_t ensure_dynamic_slot(const std::string &path, SeriesAccumulator *series) {
  auto [it, inserted] = series->dynamic_slots.try_emplace(path, series->dynamic_series.size());
  if (inserted) series->dynamic_series.push_back(RouteSeries{.path = path});
  return it->second;
}

RouteSeries *ensure_dynamic_series(const std::string &path, SeriesAccumulator *series) {
  return &series->dynamic_series[ensure_dynamic_slot(path, series)];
}

void append_dynamic_scalar_point(const std::string &path, double tm, double value, SeriesAccumulator *series) {
  append_fixed_scalar_point(ensure_dynamic_series(path, series), tm, value);
}

RouteSeries *ensure_list_scalar_series(const std::string &base_path, size_t index, SeriesAccumulator *series) {
  std::vector<size_t> &slots = series->list_scalar_slots[base_path];
  if (slots.size() <= index) slots.resize(index + 1, INVALID_SLOT);
  if (slots[index] == INVALID_SLOT) slots[index] = ensure_dynamic_slot(base_path + "/" + std::to_string(index), series);
  return &series->dynamic_series[slots[index]];
}

void append_text_point(RouteSeries *series, double tm, capnp::Text::Reader text, SeriesAccumulator *accumulator) {
  const double value = accumulator->enum_info[series->path].text_value(std::string(text.begin(), text.size()));
  append_fixed_scalar_point(series, tm, value);
}

void append_can_frame(CanServiceKind, uint8_t, uint32_t, uint16_t, capnp::Data::Reader, double, SeriesAccumulator *) {}
void decode_can_frame(const dbc::Database *, const std::string &, uint8_t, uint32_t, const uint8_t *, size_t, double,
                      SeriesAccumulator *) {}

#include "tools/cabana/streams/generated_log_extractors.h"

}

std::vector<LogSeries> LogSeriesStore::extract(const std::vector<Event> &events, uint64_t begin_mono_time) {
  static const std::vector<std::string> &fixed_paths = log_extract::static_event_fixed_paths();

  log_extract::SeriesAccumulator acc;
  acc.fixed_series.resize(fixed_paths.size());
  for (size_t i = 0; i < fixed_paths.size(); ++i) acc.fixed_series[i].path = fixed_paths[i];

  const double time_offset = begin_mono_time / 1e9;
  for (const Event &e : events) {
    if (e.eidx_segnum != -1 || e.which == cereal::Event::Which::CAN || e.which == cereal::Event::Which::SENDCAN) continue;
    try {
      capnp::FlatArrayMessageReader reader(e.data);
      log_extract::append_event_static_reader(e.which, reader.getRoot<cereal::Event>(), nullptr, true, time_offset, &acc);
    } catch (const kj::Exception &) {
    }
  }

  std::vector<LogSeries> out;
  auto take = [&](log_extract::RouteSeries &s) {
    if (s.times.empty()) return;
    LogSeries ls{.path = std::move(s.path), .times = std::move(s.times), .values = std::move(s.values)};
    if (auto it = acc.enum_info.find(ls.path); it != acc.enum_info.end()) {
      ls.enum_names = std::move(it->second.names);
      ls.text = it->second.is_text;
    }
    out.push_back(std::move(ls));
  };
  for (auto &s : acc.fixed_series) take(s);
  for (auto &s : acc.dynamic_series) take(s);
  return out;
}

namespace {
// Only the built-in presets have native implementations. Never evaluate layout code.
enum class Op { Distance, Lateral, ActiveLateral, Mph, Kmh, Lag, Zero, Curvature, Yaw, RateLimited, Accel };

struct Formula {
  Op op;
  std::vector<std::string> inputs;
};

const Formula *formulaFor(const std::string &name) {
  static const std::unordered_map<std::string, Formula> formulas = {
    {"haversine distance [m]", {Op::Distance,
      {"/gpsLocationExternal/latitude", "/gpsLocationExternal/longitude", "/liveLocationKalmanDEPRECATED/positionGeodetic/value/0", "/liveLocationKalmanDEPRECATED/positionGeodetic/value/1"}}},
    {"Actual lateral accel (roll compensated)", {Op::Lateral,
      {"/controlsState/curvature", "/carState/vEgo", "/vehicleParameters/roll"}}},
    {"Desired lateral accel (roll compensated)", {Op::Lateral,
      {"/controlsState/desiredCurvature", "/carState/vEgo", "/vehicleParameters/roll"}}},
    {"roll compensated lateral acceleration", {Op::ActiveLateral,
      {"/controlsState/curvature", "/carState/vEgo", "/vehicleParameters/roll", "/carState/steeringPressed", "/carControl/latActive"}}},
    {"carState.vEgo mph", {Op::Mph,
      {"/carState/vEgo"}}},
    {"carState.vEgo kmh", {Op::Kmh,
      {"/carState/vEgo"}}},
    {"opendbc default steering lag", {Op::Lag,
      {"/carParams/steerActuatorDelay"}}},
    {"Zero", {Op::Zero,
      {"/carState/canValid"}}},
    {"engaged curvature plan", {Op::Curvature,
      {"/modelV2/action/desiredCurvature", "/carState/steeringPressed", "/carControl/enabled"}}},
    {"engaged curvature vehicle model", {Op::Curvature,
      {"/controlsState/curvature", "/carState/steeringPressed", "/carControl/enabled"}}},
    {"engaged curvature yaw", {Op::Yaw,
      {"/carControl/angularVelocity/2", "/carState/steeringPressed", "/carControl/enabled", "/carState/vEgo"}}},
    {"steering rate limited", {Op::RateLimited,
      {"/carControl/actuators/torque", "/carOutput/actuatorsOutput/torque", "/carControl/actuators/steeringAngleDeg", "/carOutput/actuatorsOutput/steeringAngleDeg"}}},
    {"engaged_accel_plan", {Op::Accel,
      {"/longitudinalPlan/accels/0", "/carState/brakePressed", "/carState/gasPressed", "/carControl/enabled"}}},
    {"engaged_accel_actuator", {Op::Accel,
      {"/carControl/actuators/accel", "/carState/brakePressed", "/carState/gasPressed", "/carControl/enabled"}}},
    {"engaged_accel_actual", {Op::Accel,
      {"/carState/aEgo", "/carState/brakePressed", "/carState/gasPressed", "/carControl/enabled"}}},
  };
  auto it = formulas.find(name);
  return it == formulas.end() ? nullptr : &it->second;
}

double evaluate(Op op, double time, const std::array<double, 5> &v, double &last_bad) {
  const auto [x, a, b, c, d] = v;
  switch (op) {
    case Op::Distance: {
      constexpr double rad = 3.14159265358979323846 / 180.0;
      const double dy = std::sin((b - x) * rad / 2);
      const double dx = std::sin((c - a) * rad / 2);
      const double h = std::clamp(dy * dy + std::cos(x * rad) * std::cos(b * rad) * dx * dx, 0.0, 1.0);
      return 2 * 6378137.0 * std::atan2(std::sqrt(h), std::sqrt(1 - h));
    }
    case Op::ActiveLateral:
      if (c != 0 || d != 1) return 0;
      [[fallthrough]];
    case Op::Lateral: return x * (a * a) - b * 9.81;
    case Op::Mph: return x * 2.23694;
    case Op::Kmh: return x * 3.6;
    case Op::Lag: return x + 0.2;
    case Op::Zero: return 0;
    case Op::RateLimited: return std::abs(x - a) > 0.001 || std::abs(b - c) > 0.05;
    case Op::Accel:
      if (a != 0 || b != 0 || c == 0) last_bad = time;
      return time > last_bad + 5 ? x : 0;
    case Op::Curvature:
    case Op::Yaw:
      if (a == 1 || b == 0) last_bad = time;
      if (time <= last_bad + 5) return 0;
      // Undefined yaw curvature at standstill must not produce an infinite chart value.
      return op == Op::Yaw ? (c == 0 ? std::numeric_limits<double>::quiet_NaN() : x / c) : x;
  }
  return 0;
}
}  // namespace

bool LogSeriesStore::matchesPreset(const std::string &name, const std::vector<std::string> &inputs) {
  const auto *formula = formulaFor(name);
  return formula && formula->inputs == inputs;
}

void LogSeriesStore::updatePreset(int index, const std::vector<int> &inputs) {
  LogSeries &out = series_[index];
  out.times.clear();
  out.values.clear();
  for (int id : inputs) {
    if (series_[id].times.empty() || series_[id].text) return;
  }
  const Op op = formulaFor(out.path)->op;
  const auto &ref = series_[inputs.front()];
  std::array<size_t, 5> cursor{};
  std::array<double, 5> values{};
  double last_bad = -5;
  for (size_t i = 0; i < ref.times.size(); ++i) {
    const double time = ref.times[i];
    values[0] = ref.values[i];
    // Match JotPluggler's right-sided search and endpoint clamping.
    for (size_t j = 1; j < inputs.size(); ++j) {
      const auto &s = series_[inputs[j]];
      auto &k = cursor[j];
      while (k + 1 < s.times.size() && s.times[k + 1] <= time) ++k;
      values[j] = s.values[k];
    }
    const double value = evaluate(op, time, values, last_bad);
    if (!std::isfinite(value)) continue;
    out.times.push_back(time);
    out.values.push_back(value);
  }
  updateSignal(index);
}

std::vector<int> LogSeriesStore::merge(std::vector<LogSeries> &&batch) {
  std::vector<int> changed;
  changed.reserve(batch.size());
  for (LogSeries &src : batch) {
    const int index = ensure(src.path);
    LogSeries &dst = series_[index];

    if (src.text) {
      dst.text = true;
      for (double &v : src.values) {
        const std::string &name = src.enum_names[(size_t)v];
        auto it = std::find(dst.enum_names.begin(), dst.enum_names.end(), name);
        if (it == dst.enum_names.end()) it = dst.enum_names.insert(dst.enum_names.end(), name);
        v = double(it - dst.enum_names.begin());
      }
    } else if (dst.enum_names.empty()) {
      dst.enum_names = std::move(src.enum_names);
    }

    auto pos = std::upper_bound(dst.times.begin(), dst.times.end(), src.times.front());
    const auto offset = pos - dst.times.begin();
    dst.times.insert(pos, src.times.begin(), src.times.end());
    dst.values.insert(dst.values.begin() + offset, src.values.begin(), src.values.end());

    updateSignal(index);
    changed.push_back(index);
  }
  for (const auto &[index, inputs] : presets_) {
    if (std::any_of(inputs.begin(), inputs.end(), [&](int id) {
          return std::find(changed.begin(), changed.end(), id) != changed.end();
        })) {
      updatePreset(index, inputs);
      changed.push_back(index);
    }
  }
  for (auto &[index, t] : derived_) {
    if (std::find(changed.begin(), changed.end(), t.source) != changed.end()) {
      updateDerived(index);
      changed.push_back(index);
    }
  }
  return changed;
}

void LogSeriesStore::updateDerived(int index) {
  const Transform &t = derived_.at(index);
  const LogSeries &src = series_[t.source];
  LogSeries &dst = series_[index];
  dst.times.clear();
  dst.values.clear();
  dst.enum_names = t.derivative ? std::vector<std::string>{} : src.enum_names;
  dst.text = !t.derivative && src.text;
  for (size_t i = t.derivative ? 1 : 0; i < src.times.size(); ++i) {
    double value = src.values[i];
    if (t.derivative) {
      const double dt = t.dt > 0 ? t.dt : src.times[i] - src.times[i - 1];
      if (dt <= 0) continue;
      value = (src.values[i] - src.values[i - 1]) / dt;
    }
    dst.times.push_back(src.times[i]);
    dst.values.push_back(value * t.scale + t.offset);
  }
  updateSignal(index);
}

int LogSeriesStore::find(const std::string &path) const {
  auto it = index_.find(path);
  return it != index_.end() ? it->second : -1;
}

int LogSeriesStore::ensure(const std::string &path) {
  auto [it, inserted] = index_.try_emplace(path, (int)series_.size());
  if (inserted) {
    series_.push_back(LogSeries{.path = path});
    signals_.emplace_back();
    cabana::Signal &sig = signals_.back();
    sig.name = path;
    sig.factor = 1.0;
    sig.offset = 0;
    sig.min = std::numeric_limits<double>::lowest();
    sig.max = std::numeric_limits<double>::max();
    const size_t hash = std::hash<std::string>{}(path);
    sig.color = CabanaColor::fromHsv((hash % 360) / 360.0f, 0.5f, 0.85f);
    updateSignal(it->second);

    if (const auto *preset = formulaFor(path)) {
      const int index = it->second;
      auto &inputs = presets_[index];
      for (const auto &input : preset->inputs) inputs.push_back(ensure(input));
      updatePreset(index, inputs);
      return index;
    }

    if (const size_t colon = path.find(':'); colon != std::string::npos) {
      Transform t;
      for (const std::string &part : utils::split(path.substr(colon + 1), ':')) {
        const size_t eq = part.find('=');
        const std::string key = part.substr(0, eq);
        const double value = eq == std::string::npos ? 0 : std::strtod(part.c_str() + eq + 1, nullptr);
        if (key == "deriv") {
          t.derivative = true;
          t.dt = value;
        } else if (key == "scale") {
          t.scale = value;
        } else if (key == "offset") {
          t.offset = value;
        }
      }
      const int index = it->second;
      t.source = ensure(path.substr(0, colon));
      derived_[index] = t;
      updateDerived(index);
      return index;
    }
  }
  return it->second;
}

int LogSeriesStore::indexOf(const cabana::Signal *sig) const {
  for (size_t i = 0; i < signals_.size(); ++i) {
    if (&signals_[i] == sig) return (int)i;
  }
  return -1;
}

void LogSeriesStore::updateSignal(int index) {
  const LogSeries &s = series_[index];
  cabana::Signal &sig = signals_[index];
  sig.val_desc.clear();
  for (size_t i = 0; i < s.enum_names.size(); ++i) {
    if (!s.enum_names[i].empty()) sig.val_desc.emplace_back(double(i), s.enum_names[i]);
  }
  const bool integer = std::all_of(s.values.begin(), s.values.end(), [](double v) { return v == (int64_t)v; });
  sig.precision = integer ? 0 : 4;
}

void LogSeriesStore::clear() {
  presets_.clear();
  derived_.clear();
  series_.clear();
  signals_.clear();
  index_.clear();
}
