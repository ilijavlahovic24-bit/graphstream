use inkwell::context::Context;
use inkwell::values::BasicValueEnum;
use inkwell::OptimizationLevel;
use tql_parser::ast::ComparisonOp;

use super::ir::{Inst, Program};

#[derive(Debug, thiserror::Error)]
pub enum CodegenError {
    #[error("LLVM error: {0}")]
    Llvm(String),
    #[error("module verification failed: {0}")]
    Verify(String),
}

pub type KernelFn = unsafe extern "C" fn(
    *const f64,   // f64_slots (flat array)
    *const u8,    // bool_slots (flat array)
    usize,        // n
    *mut u8,      // out_mask
);

pub struct CompiledKernel {
    pub func: KernelFn,
    pub n_f64: usize,
    pub n_bool: usize,
}

pub struct JitCompiler {
    context: Context,
}

impl JitCompiler {
    pub fn new() -> Self {
        Self { context: Context::create() }
    }

    pub fn compile(&self, program: &Program) -> Result<CompiledKernel, CodegenError> {
        let module = self.context.create_module("tql_where");
        let builder = self.context.create_builder();

        let f64_ty = self.context.f64_type();
        let u8_ty = self.context.i8_type();
        let usize_ty = self.context.i64_type();
        let ptr_ty = self.context.ptr_type(inkwell::AddressSpace::default());

        // fn(*const f64, *const u8, usize, *mut u8)
        let fn_ty = self.context.void_type().fn_type(
            &[
                ptr_ty.into(),
                ptr_ty.into(),
                usize_ty.into(),
                ptr_ty.into(),
            ],
            false,
        );

        let function = module.add_function("tql_where_kernel", fn_ty, None);
        let entry = self.context.append_basic_block(function, "entry");
        builder.position_at_end(entry);

        let f64_ptr = function.get_nth_param(0).unwrap().into_pointer_value();
        let bool_ptr = function.get_nth_param(1).unwrap().into_pointer_value();
        let n_val = function.get_nth_param(2).unwrap().into_int_value();
        let out_ptr = function.get_nth_param(3).unwrap().into_pointer_value();

        let loop_block = self.context.append_basic_block(function, "loop");
        let body_block = self.context.append_basic_block(function, "body");
        let exit_block = self.context.append_basic_block(function, "exit");

        // entry -> loop
        builder.build_unconditional_branch(loop_block).map_err(|e| CodegenError::Llvm(e.to_string()))?;

        // FIX: phi mora da bude u `loop` bloku (ima dva prethodnika: entry i body),
        // a ne u `entry` bloku koji nema prethodnika.
        builder.position_at_end(loop_block);
        let i_phi = builder.build_phi(usize_ty, "i").map_err(|e| CodegenError::Llvm(e.to_string()))?;
        i_phi.add_incoming(&[(&usize_ty.const_zero(), entry)]);

        let i_val = i_phi.as_basic_value().into_int_value();
        let cond = builder.build_int_compare(inkwell::IntPredicate::ULT, i_val, n_val, "cond")
            .map_err(|e| CodegenError::Llvm(e.to_string()))?;
        builder.build_conditional_branch(cond, body_block, exit_block).map_err(|e| CodegenError::Llvm(e.to_string()))?;

        builder.position_at_end(body_block);
        let mut regs: Vec<Option<BasicValueEnum>> = vec![None; program.max_reg as usize + 1];

        for inst in &program.insts {
            match inst {
                Inst::LoadF64 { dst, slot } => {
                    let slot_val = usize_ty.const_int(*slot as u64, false);
                    let offset = builder.build_int_mul(slot_val, n_val, "offset").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    let idx = builder.build_int_add(offset, i_val, "idx").map_err(|e| CodegenError::Llvm(e.to_string()))?;

                    let val_ptr = unsafe { builder.build_gep(f64_ty, f64_ptr, &[idx], "vptr") }
                        .map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    let v = builder.build_load(f64_ty, val_ptr, "v").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    regs[*dst as usize] = Some(v);
                }
                Inst::LoadBool { dst, slot } => {
                    let slot_val = usize_ty.const_int(*slot as u64, false);
                    let offset = builder.build_int_mul(slot_val, n_val, "offset").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    let idx = builder.build_int_add(offset, i_val, "idx").map_err(|e| CodegenError::Llvm(e.to_string()))?;

                    let val_ptr = unsafe { builder.build_gep(u8_ty, bool_ptr, &[idx], "bptr") }
                        .map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    let b = builder.build_load(u8_ty, val_ptr, "b").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    let zero = u8_ty.const_zero();
                    // Rezultat je i1 (bool registar je uvek i1).
                    let bool_val = builder.build_int_compare(inkwell::IntPredicate::NE, b.into_int_value(), zero, "b_bool")
                        .map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    regs[*dst as usize] = Some(bool_val.into());
                }
                Inst::CmpF64Const { dst, src, constant, op } => {
                    let lhs = regs[*src as usize].unwrap().into_float_value();
                    let rhs = f64_ty.const_float(*constant);
                    let pred = f64_pred(*op);
                    let cmp = builder.build_float_compare(pred, lhs, rhs, "f_cmp").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    regs[*dst as usize] = Some(cmp.into());
                }
                Inst::CmpBoolConst { dst, src, constant, op } => {
                    let lhs = regs[*src as usize].unwrap().into_int_value();
                    // FIX: lhs je i1 (iz LoadBool), pa konstanta mora da bude istog tipa,
                    // a ne i8, inače je poređenje nevalidno.
                    let rhs = lhs.get_type().const_int(*constant as u64, false);
                    let pred = bool_pred(*op);
                    let cmp = builder.build_int_compare(pred, lhs, rhs, "b_cmp").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    regs[*dst as usize] = Some(cmp.into());
                }
                Inst::And { dst, a, b } => {
                    let av = regs[*a as usize].unwrap().into_int_value();
                    let bv = regs[*b as usize].unwrap().into_int_value();
                    let r = builder.build_and(av, bv, "and").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    regs[*dst as usize] = Some(r.into());
                }
                Inst::Or { dst, a, b } => {
                    let av = regs[*a as usize].unwrap().into_int_value();
                    let bv = regs[*b as usize].unwrap().into_int_value();
                    let r = builder.build_or(av, bv, "or").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    regs[*dst as usize] = Some(r.into());
                }
                Inst::Not { dst, a } => {
                    let av = regs[*a as usize].unwrap().into_int_value();
                    let r = builder.build_not(av, "not").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    regs[*dst as usize] = Some(r.into());
                }
                Inst::Return { reg } => {
                    let result = regs[*reg as usize].unwrap().into_int_value();
                    let out_u8 = builder.build_int_z_extend(result, u8_ty, "out_u8").map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    let dst_ptr = unsafe { builder.build_gep(u8_ty, out_ptr, &[i_val], "dst_ptr") }.map_err(|e| CodegenError::Llvm(e.to_string()))?;
                    builder.build_store(dst_ptr, out_u8).map_err(|e| CodegenError::Llvm(e.to_string()))?;
                }
            }
        }

        // body ima samo jedan blok, pa je back-edge iz body_block.
        let one = usize_ty.const_int(1, false);
        let next_i = builder.build_int_add(i_val, one, "next_i").map_err(|e| CodegenError::Llvm(e.to_string()))?;
        i_phi.add_incoming(&[(&next_i, body_block)]);
        builder.build_unconditional_branch(loop_block).map_err(|e| CodegenError::Llvm(e.to_string()))?;

        builder.position_at_end(exit_block);
        builder.build_return(None).map_err(|e| CodegenError::Llvm(e.to_string()))?;

        module.verify().map_err(|e| CodegenError::Verify(e.to_string()))?;

        let engine = module.create_jit_execution_engine(OptimizationLevel::Aggressive)
            .map_err(|e| CodegenError::Llvm(e.to_string()))?;

        // FIX: umesto transmute_copy nad JitFunction (raspored polja nije garantovan),
        // uzimamo adresu funkcije direktno.
        let addr = engine
            .get_function_address("tql_where_kernel")
            .map_err(|e| CodegenError::Llvm(e.to_string()))?;
        let func: KernelFn = unsafe { std::mem::transmute::<usize, KernelFn>(addr) };

        // "Zaboravljamo" engine da se JIT kod ne bi oslobodio iz memorije.
        // NAPOMENA: ovo curi memoriju po kernelu, ali je keš ograničen na 1024 unosa.
        std::mem::forget(engine);

        Ok(CompiledKernel { func, n_f64: program.n_f64_slots(), n_bool: program.n_bool_slots() })
    }
}

fn f64_pred(op: ComparisonOp) -> inkwell::FloatPredicate {
    use inkwell::FloatPredicate::*;
    match op {
        ComparisonOp::Eq => OEQ,
        ComparisonOp::NotEq => ONE,
        ComparisonOp::Lt => OLT,
        ComparisonOp::Le => OLE,
        ComparisonOp::Gt => OGT,
        ComparisonOp::Ge => OGE,
    }
}

fn bool_pred(op: ComparisonOp) -> inkwell::IntPredicate {
    use inkwell::IntPredicate::*;
    match op {
        ComparisonOp::Eq => EQ,
        ComparisonOp::NotEq => NE,
        _ => EQ,
    }
}