using System;

namespace Beskar.Leases.Generator.Helpers;

internal ref struct TextWriterIndentSlim : IDisposable
{
   private const string IndentUnit = "   ";

   private BufferWriter<char> _writer;
   private int _indentLevel;
   private bool _atLineStart;

   public TextWriterIndentSlim(Span<char> initialBuffer)
   {
      _writer = new BufferWriter<char>(initialBuffer);
      _indentLevel = 0;
      _atLineStart = true;
   }

   public void IncreaseIndent() => _indentLevel++;

   public void DecreaseIndent()
   {
      if (_indentLevel > 0)
      {
         _indentLevel--;
      }
   }

   public void WriteLine()
   {
      _writer.Write('\n');
      _atLineStart = true;
   }

   public void WriteLine(ReadOnlySpan<char> text)
   {
      if (!text.IsEmpty)
      {
         WriteIndentIfNeeded();
         _writer.Write(text);
      }

      _writer.Write('\n');
      _atLineStart = true;
   }

   public void OpenBlock()
   {
      WriteLine("{".AsSpan());
      IncreaseIndent();
   }

   public void CloseBlock()
   {
      DecreaseIndent();
      WriteLine("}".AsSpan());
   }

   public readonly unsafe override string ToString()
   {
      var span = _writer.WrittenSpan;

      if (span.IsEmpty)
      {
         return string.Empty;
      }

      fixed (char* ptr = span)
      {
         return new string(ptr, 0, span.Length);
      }
   }

   public void Dispose() => _writer.Dispose();

   private void WriteIndentIfNeeded()
   {
      if (!_atLineStart)
      {
         return;
      }

      for (var i = 0; i < _indentLevel; i++)
      {
         _writer.Write(IndentUnit.AsSpan());
      }

      _atLineStart = false;
   }
}
