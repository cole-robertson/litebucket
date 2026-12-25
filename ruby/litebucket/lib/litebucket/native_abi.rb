# frozen_string_literal: true

module LiteBucket
  # Thin C-ABI loader preferring the precompiled `ffi` gem (zero `libffi-dev` needed on Ruby 4.0
  # slim Docker images, plus automatic GVL release via `blocking: true`) with seamless fallback to
  # stdlib `fiddle` when running standalone without `ffi`.
  module NativeABI
    BACKEND = begin
      require "ffi"
      :ffi
    rescue LoadError
      begin
        require "fiddle"
        :fiddle
      rescue LoadError
        nil
      end
    end

    # Mutable C output buffer compatible with both `ffi` and `fiddle` backends.
    class OutBuf
      attr_reader :size

      def initialize(size)
        @size = size
        if BACKEND == :ffi
          @buf = FFI::MemoryPointer.new(:char, size)
        else
          @buf = +"\0" * size
        end
      end

      # For {LiteBucket.run_json_op}: large, and not filled with zeros, so unused memory costs nothing.
      def self.uninitialized(size)
        allocate.tap do |out|
          out.instance_variable_set(:@size, size)
          buf = BACKEND == :ffi ? FFI::MemoryPointer.new(:char, size, false) : Fiddle::Pointer.malloc(size, Fiddle::RUBY_FREE)
          out.instance_variable_set(:@buf, buf)
        end
      end

      def arg
        @buf.is_a?(String) ? Fiddle::Pointer[@buf] : @buf
      end

      def read_bytes(len)
        return "" if len <= 0

        if BACKEND == :ffi
          @buf.get_bytes(0, len).force_encoding(Encoding::UTF_8)
        else
          (@buf.is_a?(String) ? @buf.byteslice(0, len) : @buf[0, len]).force_encoding(Encoding::UTF_8)
        end
      end

      def read_c_string
        if BACKEND == :ffi
          @buf.read_string.force_encoding(Encoding::UTF_8)
        else
          @buf.split("\0", 2).first.to_s.force_encoding(Encoding::UTF_8)
        end
      end
    end

    class << self
      def backend
        BACKEND
      end

      def open_library(path)
        return nil unless path && BACKEND

        @libs ||= {}
        @libs[path] ||= if BACKEND == :ffi
                          FFI::DynamicLibrary.open(
                            path,
                            FFI::DynamicLibrary::RTLD_LAZY | FFI::DynamicLibrary::RTLD_LOCAL
                          )
                        else
                          Fiddle.dlopen(path)
                        end
      rescue StandardError
        nil
      end

      # Bind a C symbol from `path`. Types use abstract symbols:
      # `:string`, `:out_buf`, `:size_t`, `:ssize_t`, `:int64`, `:int`, `:void`.
      def bind(path, sym_name, arg_types, ret_type, blocking: false)
        lib = open_library(path)
        return nil unless lib

        if BACKEND == :ffi
          sym = lib.find_function(sym_name)
          return nil unless sym

          ffi_args = arg_types.map { |t| map_ffi_type(t) }
          ffi_ret = map_ffi_type(ret_type)
          fn = FFI::Function.new(ffi_ret, ffi_args, sym, blocking: blocking)
          lambda do |*args|
            converted = args.each_with_index.map do |val, idx|
              case arg_types[idx]
              when :out_buf then val.arg
              when :string
                if val.nil?
                  nil
                else
                  s = val.to_s
                  raise ArgumentError, "FFI string argument contains NUL byte" if s.include?("\0")

                  s
                end
              else val
              end
            end
            fn.call(*converted)
          end
        else
          sym = lib[sym_name]
          fiddle_args = arg_types.map { |t| map_fiddle_type(t) }
          fiddle_ret = map_fiddle_type(ret_type)
          fn = Fiddle::Function.new(sym, fiddle_args, fiddle_ret)
          lambda do |*args|
            pinned_strings = []
            converted = args.each_with_index.map do |val, idx|
              case arg_types[idx]
              when :out_buf then val.arg
              when :string
                if val.nil?
                  Fiddle::NULL
                else
                  s = val.to_s
                  raise ArgumentError, "FFI string argument contains NUL byte" if s.include?("\0")

                  pinned_strings << s
                  Fiddle::Pointer[s]
                end
              else val
              end
            end
            begin
              fn.call(*converted)
            ensure
              pinned_strings.clear
            end
          end
        end
      rescue StandardError
        nil
      end

      private

      def map_ffi_type(t)
        case t
        when :string  then :string
        when :out_buf then :pointer
        when :size_t  then :size_t
        when :ssize_t then :ssize_t
        when :int64   then :int64
        when :int     then :int
        when :void    then :void
        else raise ArgumentError, "unsupported FFI type: #{t.inspect}"
        end
      end

      def map_fiddle_type(t)
        case t
        when :string, :out_buf then Fiddle::TYPE_VOIDP
        when :size_t           then Fiddle::TYPE_SIZE_T
        when :ssize_t          then Fiddle::TYPE_SSIZE_T
        when :int64            then Fiddle::TYPE_LONG_LONG
        when :int              then Fiddle::TYPE_INT
        when :void             then Fiddle::TYPE_VOID
        else raise ArgumentError, "unsupported Fiddle type: #{t.inspect}"
        end
      end
    end
  end
end
