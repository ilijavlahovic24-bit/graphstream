use serde_json::Value as JsonValue;
use tql_parser::ast::{Condition, PropertyCondition, PropertyRef, Value as AstValue, ComparisonOp, WhereClause};

use super::ir::{Inst, Program, Reg, SlotDef, MAX_BOOL_SLOTS, MAX_F64_SLOTS};

#[derive(Debug, thiserror::Error)]
pub enum LowerError {
    #[error("unsupported construct: {0}")]
    Unsupported(&'static str),
    #[error("too many slots")]
    TooManySlots,
    #[error("property value type is not supported")]
    ValueType,
    #[error("empty WHERE clause")]
    Empty,
}

struct Ctx {
    insts: Vec<Inst>,
    slots: Vec<SlotDef>,
    next_reg: u16,
}

impl Ctx {
    fn new() -> Self { Self { insts: Vec::new(), slots: Vec::new(), next_reg: 0 } }
    fn alloc_reg(&mut self) -> Reg { let r = self.next_reg; self.next_reg += 1; r }

    fn slot_for_f64(&mut self, pref: &PropertyRef) -> Result<u16, LowerError> {
        let def = SlotDef::F64 { binding: pref.binding.clone(), property: pref.property.clone() };
        // Indeks se računa unutar f64 slotova, ne u celoj listi `slots`.
        let mut idx: u16 = 0;
        for s in &self.slots {
            if s == &def { return Ok(idx); }
            if matches!(s, SlotDef::F64 { .. }) { idx += 1; }
        }
        if idx as usize >= MAX_F64_SLOTS { return Err(LowerError::TooManySlots); }
        self.slots.push(def);
        Ok(idx)
    }

    fn slot_for_bool(&mut self, pref: &PropertyRef) -> Result<u16, LowerError> {
        let def = SlotDef::Bool { binding: pref.binding.clone(), property: pref.property.clone() };
        // Indeks se računa unutar bool slotova.
        let mut idx: u16 = 0;
        for s in &self.slots {
            if s == &def { return Ok(idx); }
            if matches!(s, SlotDef::Bool { .. }) { idx += 1; }
        }
        if idx as usize >= MAX_BOOL_SLOTS { return Err(LowerError::TooManySlots); }
        self.slots.push(def);
        Ok(idx)
    }
}

pub fn lower_where(w: &WhereClause) -> Result<Program, LowerError> {
    if w.conditions.is_empty() { return Err(LowerError::Empty); }

    let mut ctx = Ctx::new();
    let mut regs = Vec::new();
    for c in &w.conditions {
        regs.push(lower_condition(&mut ctx, c)?);
    }

    let mut acc = regs[0];
    for &r in &regs[1..] {
        let dst = ctx.alloc_reg();
        ctx.insts.push(Inst::And { dst, a: acc, b: r });
        acc = dst;
    }

    let mut insts = ctx.insts;
    insts.push(Inst::Return { reg: acc });
    Ok(Program { insts, slots: ctx.slots, max_reg: ctx.next_reg })
}

fn lower_condition(ctx: &mut Ctx, c: &Condition) -> Result<Reg, LowerError> {
    match c {
        Condition::Property(PropertyCondition::Value { left, op, right }) => {
            lower_property_value(ctx, left, *op, right)
        }
        Condition::Property(PropertyCondition::Property { .. }) => {
            Err(LowerError::Unsupported("property-vs-property comparison"))
        }
        _ => Err(LowerError::Unsupported("temporal condition")),
    }
}

fn lower_property_value(ctx: &mut Ctx, left: &PropertyRef, op: ComparisonOp, right: &AstValue) -> Result<Reg, LowerError> {
    let rhs = ast_value_to_json(right);
    match rhs {
        JsonValue::Bool(b) => {
            let slot = ctx.slot_for_bool(left)?;
            let src = ctx.alloc_reg();
            ctx.insts.push(Inst::LoadBool { dst: src, slot });
            let dst = ctx.alloc_reg();
            ctx.insts.push(Inst::CmpBoolConst { dst, src, constant: b, op });
            Ok(dst)
        }
        JsonValue::Number(n) => {
            let f = n.as_f64().ok_or(LowerError::ValueType)?;
            let slot = ctx.slot_for_f64(left)?;
            let src = ctx.alloc_reg();
            ctx.insts.push(Inst::LoadF64 { dst: src, slot });
            let dst = ctx.alloc_reg();
            ctx.insts.push(Inst::CmpF64Const { dst, src, constant: f, op });
            Ok(dst)
        }
        _ => Err(LowerError::ValueType),
    }
}

fn ast_value_to_json(v: &AstValue) -> JsonValue {
    match v {
        AstValue::Int(n) => JsonValue::from(*n),
        AstValue::Float(x) => JsonValue::from(*x),
        AstValue::String(s) => JsonValue::from(s.clone()),
        AstValue::Bool(b) => JsonValue::from(*b),
        AstValue::Null => JsonValue::Null,
    }
}